# frozen_string_literal: true

# Demonstrate one reusable resource per worker and owner-local cleanup.
#
# Run from the repository root with:
#
#   bundle exec ruby -Ilib examples/worker_local_resource.rb

Warning[:experimental] = false # suppress the Ractor API experimental warning

require "ractor/forge"

WORKERS = 3
events = Ractor::Port.new

factory = Ractor.shareable_proc do |worker_index|
  owner_id = Ractor.current.object_id
  events << [:opened, worker_index, owner_id]
  { worker_index:, owner_id:, uses: 0, events: }
end

closer = Ractor.shareable_proc do |resource|
  resource[:events] << [:closed, resource[:worker_index], resource[:owner_id],
                        Ractor.current.object_id, resource[:uses]]
end

work = Ractor.shareable_proc do |record, context|
  resource = context.resource
  resource[:uses] += 1
  resource[:events] << [:used, record, resource[:worker_index], resource[:owner_id],
                        Ractor.current.object_id, resource[:uses]]
  [record, resource[:worker_index], resource[:uses]]
end

pool = Ractor::Forge::Pool.new(
  size: WORKERS,
  capacity: 12,
  worker_resource: { factory:, close: closer },
  &work
)

begin
  pool.start
  opened = WORKERS.times.map { events.receive }
  raise "pool started before all resources were created" unless opened.size == WORKERS

  futures = (1..12).map { |record| pool.submit(record) }
  results = futures.map(&:value)
  pool.shutdown

  used = 12.times.map { events.receive }
  closed = WORKERS.times.map { events.receive }
  raise "resource use escaped its owner Ractor" unless used.all? { |event| event[3] == event[4] }
  raise "resource cleanup escaped its owner Ractor" unless closed.all? { |event| event[2] == event[3] }

  puts "pool.start returned after #{opened.size} worker resources were ready"
  puts "results [record, worker index, uses on that worker]: #{results.inspect}"
  puts "worker use counts: #{used.group_by { |event| event[2] }.transform_values(&:size).inspect}"
  puts "closed resources: #{closed.map { |event| [event[1], event[4]] }.inspect}"
ensure
  pool.shutdown unless %i[stopped cancelled failed].include?(pool.state)
end
