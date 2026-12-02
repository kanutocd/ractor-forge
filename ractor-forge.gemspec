# frozen_string_literal: true

require_relative "lib/ractor/forge/version"

Gem::Specification.new do |spec|
  spec.name = "ractor-forge"
  spec.version = Ractor::Forge::VERSION
  spec.authors = ["Ken C. Demanawa"]
  spec.email = ["kenneth.c.demanawa@gmail.com"]

  spec.summary = "A bounded CPU job pool powered by Ruby Ractors."
  spec.description = "Ractor Forge runs independent CPU jobs in a bounded pool " \
                     "of persistent Ractor workers, with futures, graceful shutdown, " \
                     "per-task failures, and basic metrics."
  spec.license = "MIT"
  spec.required_ruby_version = ">= 4.0"

  spec.add_dependency "ractor-pipeline", ">= 0.2"

  # Specify which files should be added to the gem when it is released.
  # The `git ls-files -z` loads the files in the RubyGem that have been added into git.
  gemspec = File.basename(__FILE__)
  spec.files = IO.popen(%w[git ls-files -z], chdir: __dir__, err: IO::NULL) do |ls|
    ls.readlines("\x0", chomp: true).reject do |f|
      (f == gemspec) ||
        f.start_with?(*%w[bin/ Gemfile .gitignore test/ .github/ .rubocop.yml])
    end
  end
  spec.bindir = "exe"
  spec.executables = spec.files.grep(%r{\Aexe/}) { |f| File.basename(f) }
  spec.require_paths = ["lib"]

  # Uncomment to register a new dependency of your gem
  # spec.add_dependency "example-gem", "~> 1.0"

  # For more information and examples about making a new gem, check out our
  # guide at: https://guides.rubygems.org/make-your-own-gem/
end
