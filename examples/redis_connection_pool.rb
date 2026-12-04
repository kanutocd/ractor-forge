# frozen_string_literal: true

# Demonstrate one real Redis connection per worker, reused by that worker's jobs.
#
# Run after starting examples/compose.yaml and installing the optional examples
# bundle. See examples/README.md for the complete setup commands.

Warning[:experimental] = false # suppress the Ractor API experimental warning

require "json"
require "redis"
require "ractor/forge"

WORKERS = 2
JOBS_PER_TENANT = Integer(ENV.fetch("BENCHMARK_JOBS_PER_TENANT", "10"))
redis_url = ENV.fetch("REDIS_URL", "redis://127.0.0.1:16379/0").freeze

tenant_candidates = (0..100).map { |index| "tenant-#{index}".freeze }
tenants = Array.new(WORKERS) do |lane|
  tenant_candidates.find { |tenant| tenant.hash % WORKERS == lane }
end
raise "could not find a tenant key for every worker lane" if tenants.any?(&:nil?)

records_by_tenant = tenants.to_h do |tenant|
  records = JOBS_PER_TENANT.times.map do |sequence|
    key = "#{tenant}:item:#{sequence}".freeze
    payload = { "title" => "#{tenant} item #{sequence}",
                "body" => "Ractor Forge reads this record from Redis." }
    [key, payload]
  end
  [tenant, records]
end

seed = Redis.new(url: redis_url)
begin
  records_by_tenant.each_value do |records|
    records.each { |key, payload| seed.set(key, JSON.generate(payload)) }
  end
ensure
  seed.close
end

factory = Ractor.shareable_proc do |worker_index|
  client = Redis.new(url: redis_url)
  begin
    client.ping # eagerly open and validate this worker's connection
  rescue StandardError
    client.close
    raise
  end
  { client:, worker_index:, uses: 0 }
end

closer = Ractor.shareable_proc do |resource|
  resource[:client].close
end

work = Ractor.shareable_proc do |job, context|
  tenant, key, sequence = job
  resource = context.resource
  payload = JSON.parse(resource[:client].get(key))
  checksum = payload.fetch("body").bytes.sum
  resource[:uses] += 1
  [tenant, key, sequence, resource[:worker_index], resource[:uses],
   payload.fetch("title"), checksum]
end

pool = Ractor::Forge::Pool.new(
  size: WORKERS,
  capacity: WORKERS * JOBS_PER_TENANT,
  worker_resource: { factory:, close: closer },
  &work
)

begin
  pool.start

  serial_client = Redis.new(url: redis_url)
  serial_started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  serial_results = tenants.flat_map do |tenant|
    records_by_tenant.fetch(tenant).each_with_index.map do |(key, _payload), sequence|
      payload = JSON.parse(serial_client.get(key))
      [tenant, key, sequence, payload.fetch("title"), payload.fetch("body").bytes.sum]
    end
  end
  serial_elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - serial_started_at
  serial_client.close

  pooled_started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  submissions = tenants.flat_map do |tenant|
    records_by_tenant.fetch(tenant).each_with_index.map do |(key, _payload), sequence|
      [tenant, sequence, pool.submit([tenant, key, sequence], key: tenant)]
    end
  end
  results = submissions.map { |_tenant, _sequence, future| future.value }
  pooled_elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - pooled_started_at
  pool.shutdown

  pooled_results = results.map { |row| [row[0], row[1], row[2], row[5], row[6]] }
  raise "serial and pooled Redis results differ" unless pooled_results == serial_results

  jobs = submissions.size
  puts format("Redis serial: %.4fs (%.1f jobs/s)", serial_elapsed, jobs / serial_elapsed)
  puts format("Redis pool:   %.4fs (%.1f jobs/s)", pooled_elapsed, jobs / pooled_elapsed)
  puts format("Observed serial/pool time ratio: %.2fx", serial_elapsed / pooled_elapsed)

  worker_indexes = results.map { |row| row[3] }.uniq
  raise "tenant lanes did not use distinct Redis connections" unless worker_indexes.size == WORKERS

  tenants.each do |tenant|
    rows = results.select { |row| row[0] == tenant }.sort_by { |row| row[2] }
    worker_indexes = rows.map { |row| row[3] }.uniq
    sequences = rows.map { |row| row[2] }
    raise "#{tenant} moved between workers" unless worker_indexes.size == 1
    raise "#{tenant} jobs did not execute FIFO" unless sequences == (0...JOBS_PER_TENANT).to_a
  end

  puts "Redis worker-local connection results [tenant, key, sequence, worker, uses, title, checksum] (sample):"
  results.first(5).each { |result| puts "  #{result.inspect}" }
  puts "  ... #{results.size - 5} more jobs" if results.size > 5
ensure
  pool.shutdown unless %i[stopped cancelled failed].include?(pool.state)
end
