# @strait/config

`tsconfig` presets for TypeScript packages of this repository. No workspace extends them: `apps/app` has its own
`tsconfig.json`. No runtime code is exported.

## Files

- `base.json`: Base TypeScript config. Targets ES2017, enables strict mode, bundler module resolution, `noUncheckedIndexedAccess`, `verbatimModuleSyntax`, and other strict checks.
- `react-library.json`: Extends `base.json`, adds `jsx: "react-jsx"`. Intended for React library packages.

## Commands

```bash
bun run --cwd packages/config clean
```
