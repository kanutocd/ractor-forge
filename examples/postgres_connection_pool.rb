# frozen_string_literal: true

# Demonstrate one real pgvector/PostgreSQL connection per worker and reuse it
# for vector similarity queries.
#
# Run after starting examples/compose.yaml and installing the optional examples
# bundle. See examples/README.md for the complete setup commands.

Warning[:experimental] = false # suppress the Ractor API experimental warning

require "pg"
require "ractor/forge"

WORKERS = 3
JOBS_PER_LANE = 3
database_url = ENV.fetch(
  "DATABASE_URL",
  "postgres://ractor_forge:ractor_forge@127.0.0.1:15432/ractor_forge_examples"
).freeze

nearest_vectors_sql = <<~SQL
  SELECT id, label, embedding <-> $1::vector AS distance
  FROM ractor_forge_vectors
  ORDER BY embedding <-> $1::vector
  LIMIT 2
SQL

lane_candidates = (0..100).map { |index| "catalog-lane-#{index}".freeze }
lane_keys = Array.new(WORKERS) do |lane|
  lane_candidates.find { |key| key.hash % WORKERS == lane }
end
raise "could not find a key for every worker lane" if lane_keys.any?(&:nil?)

query_vectors = ["[1, 0, 0]", "[0, 1, 0]", "[0, 0.1, 0.9]"]

factory = Ractor.shareable_proc do |worker_index|
  connection = PG.connect(database_url)
  begin
    backend_pid = connection.exec("SELECT pg_backend_pid() AS pid").first.fetch("pid").to_i
  rescue StandardError
    connection.finish
    raise
  end
  { connection:, backend_pid:, worker_index:, uses: 0 }
end

closer = Ractor.shareable_proc do |resource|
  resource[:connection].finish
end

work = Ractor.shareable_proc do |job, context|
  lane_key, sequence, vector = job
  resource = context.resource
  result = resource[:connection].exec_params(nearest_vectors_sql, [vector])
  neighbors = result.map do |row|
    [row.fetch("id"), row.fetch("label"), row.fetch("distance").to_f]
  end
  result.clear
  resource[:uses] += 1
  [lane_key, sequence, vector, resource[:worker_index], resource[:backend_pid],
   resource[:uses], neighbors]
end

pool = Ractor::Forge::Pool.new(
  size: WORKERS,
  capacity: WORKERS * JOBS_PER_LANE,
  worker_resource: { factory:, close: closer },
  &work
)

begin
  pool.start
  submissions = lane_keys.flat_map do |lane_key|
    JOBS_PER_LANE.times.map do |sequence|
      vector = query_vectors[(sequence + lane_keys.index(lane_key)) % query_vectors.size]
      [lane_key, sequence, pool.submit([lane_key, sequence, vector], key: lane_key)]
    end
  end
  results = submissions.map { |_lane_key, _sequence, future| future.value }
  pool.shutdown

  backend_pids = results.map { |row| row[4] }.uniq
  raise "workers did not use distinct PostgreSQL connections" unless backend_pids.size == WORKERS

  puts "PostgreSQL worker-local connection results [lane, sequence, vector, worker, backend PID, uses, neighbors]:"
  results.each { |result| puts "  #{result.inspect}" }
ensure
  pool.shutdown unless %i[stopped cancelled failed].include?(pool.state)
end
