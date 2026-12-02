# frozen_string_literal: true

require "test_helper"

# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForgeCompatibility < Minitest::Test
  def test_mutable_inputs_are_copied_across_the_worker_boundary
    pool = Ractor::Forge::Pool.new(size: 1) { |input| input << " processed" }
    pool.start
    input = String.new("job")

    assert_equal "job processed", pool.submit(input).value
    assert_equal "job", input
  ensure
    pool&.shutdown
  end

  def test_worker_exceptions_keep_the_task_identity_and_original_class
    pool = Ractor::Forge::Pool.new(size: 1) { |_input| raise ArgumentError, "invalid payload" }
    pool.start
    future = pool.submit(:payload)

    error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_equal 1, error.task_id
    assert_equal ArgumentError.name, error.original_class
    assert_match "invalid payload", error.message
    refute_empty error.original_backtrace
  ensure
    pool&.shutdown
  end
end
# rubocop:enable Style/ClassAndModuleChildren
