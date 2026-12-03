# frozen_string_literal: true

source "https://rubygems.org"

# Specify your gem's dependencies in ractor-forge.gemspec
gemspec

# The gemspec declares the runtime dependency; use the development fork here.
gem "ractor-pipeline", git: "https://github.com/kanutocd/ractor-pipeline.git"

gem "irb"
gem "rake", "~> 13.0"

gem "minitest", "~> 5.16"

gem "rubocop", "~> 1.21"
gem "yard"

# Optional dependencies used only by examples that connect to local services.
group :examples, optional: true do
  gem "pg"
  gem "redis"
end
