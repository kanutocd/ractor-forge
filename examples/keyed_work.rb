# frozen_string_literal: true

# Demonstrate stable worker affinity, per-key execution order, and overlap
# between unrelated keys.
#
# Run from the repository root with:
#
#   bundle exec ruby -Ilib examples/keyed_work.rb

Warning[:experimental] = false # suppress the Ractor API experimental warning

require "ractor/forge"
require "timeout"

WORKERS = 2
JOBS_PER_KEY = 4
events = Ractor::Port.new
release = Ractor::Port.new

candidates = (0..100).map { |index| "tenant-#{index}".freeze }
keys = [candidates.find { |key| (key.hash % WORKERS).zero? },
        candidates.find { |key| key.hash % WORKERS == 1 }]
raise "could not find keys for both workers" if keys.any?(&:nil?)

factory = Ractor.shareable_proc { |worker_index| [worker_index, 0] }
work = Ractor.shareable_proc do |job, context|
  key, sequence = job
  worker_index, uses = context.resource
  events << [:started, key, sequence, worker_index]
  sleep 0.001 until release.closed?
  uses += 1
  context.resource[1] = uses
  [key, sequence, worker_index, uses]
end

pool = Ractor::Forge::Pool.new(
  size: WORKERS,
  capacity: keys.size * JOBS_PER_KEY,
  worker_resource: { factory: },
  &work
)

begin
  pool.start
  submissions = (0...JOBS_PER_KEY).flat_map do |sequence|
    keys.map { |key| [key, sequence, pool.submit([key, sequence], key:)] }
  end

  # Both workers must report a started job before the gate opens. This shows
  # that the separate key lanes are active at the same time.
  starts = Timeout.timeout(5) { WORKERS.times.map { events.receive } }
  started_workers = starts.map { |event| event[3] }.uniq
  raise "different keys did not start on separate workers" unless started_workers.size == WORKERS

  release.close

  results = submissions.map { |_key, _sequence, future| future.value }
  keys.each do |key|
    rows = results.select { |row| row[0] == key }.sort_by { |row| row[1] }
    sequences = rows.map { |row| row[1] }
    worker_indexes = rows.map { |row| row[2] }.uniq
    worker_use_counts = rows.map { |row| row[3] }
    raise "jobs for #{key} did not retain submission order" unless sequences == (0...JOBS_PER_KEY).to_a
    raise "jobs for #{key} moved between workers" unless worker_indexes.size == 1
    raise "jobs for #{key} did not execute FIFO" unless worker_use_counts == worker_use_counts.sort
  end

  puts "overlapping starts: #{starts.map { |event| [event[1], event[2], event[3]] }.inspect}"
  puts "per-key results [key, sequence, worker index, worker use count]:"
  keys.each { |key| puts "  #{key}: #{results.select { |row| row[0] == key }.inspect}" }
ensure
  release.close unless release.closed?
  pool.shutdown unless %i[stopped cancelled failed].include?(pool.state)
end
