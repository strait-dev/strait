# testing

Pipeline test suites: the definition a `strait.test.yaml` file holds, and the evaluation of its
assertions. No package in this repository imports it.

## Interface

- `ParseTestSuiteJSON`, `ParseTestSuiteYAML` and `FilterTests` read a `TestSuite`, and
  `Validate` checks it.
- `RunTestCase`: evaluates a `TestCase` against step and pipeline statuses the caller supplies.
- `FormatJUnitXML`: the results as JUnit XML.

## Invariants and gotchas

- It runs nothing: no pipeline starts and no mock is served. The caller supplies the statuses.
- `ParseTestSuiteYAML` reads only the JSON-compatible subset of YAML.
- The package name shadows the standard `testing` package, so import it under another name.

## Testing

Unit tests in this package.
