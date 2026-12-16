# Reflexio API Documentation Site

Interactive API reference and documentation for the Reflexio platform. Built with Next.js.

**Hosted docs:** https://www.reflexio.ai/docs

## What's Inside

- API reference for all REST endpoints (interactions, profiles, playbooks, config, search)
- Interactive API explorer for testing requests against a running server
- Schema documentation generated from the Reflexio backend

## Development Setup

```bash
cd docs
npm install
npm run dev
```

The site runs on **port 3000** by default. When started via `run_services.sh` from the project root, it runs on port 8062 instead.

## Build

```bash
npm run build
```

## Checks

```bash
npm run lint       # ESLint 10 (needs Node.js ^20.19, ^22.13 or >=24)
npm run typecheck  # TypeScript 7
```

TypeScript 7 ships no compiler API, and `eslint-config-next` (through
typescript-eslint) still needs one. The site therefore uses the side-by-side
setup from the TypeScript 7.0 release: `typescript` is an alias of
`@typescript/typescript6` (the API for ESLint, and the `tsc6` that `next build`
runs), and `@typescript/native` is TypeScript 7, whose `tsc` runs in
`npm run typecheck`. Drop the alias once typescript-eslint supports
TypeScript 7.
