# dagfoundry.com

The marketing site uses Next.js App Router, TypeScript, Tailwind CSS and locally bundled fonts. Run commands from this directory with Node 22 and pnpm 10.

```sh
pnpm install --frozen-lockfile
pnpm dev
```

Open http://localhost:3000. Run `pnpm typecheck` and `pnpm build` before publishing. Use `pnpm start` to serve the production build.

For deployment, set the Next.js project root to `dagfoundry-web` and connect dagfoundry.com in the host's domain settings. No environment variables are required.

The example selector in `app/interactive.tsx` shows prevalidated sample definitions. It does not run Airflow or send pipeline data to a server. The Python script names are illustrative. When changing an example, copy its YAML to a file and run `uv run dagfoundry validate path/to/example.yaml` from the repository root.
