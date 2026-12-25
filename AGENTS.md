# Kontor

Kontor is a framework for building and operating banking-grade services in Go. This repository holds its design documents, the deployment of the components of an environment, the thirteen packages of the runtime library, the command `kontor` with the six generators of step 3 and the two subcommands of an operator, and the declarations of the reference service. `runtime/`, `command/`, `proto/`, `deploy/` and `docs/` are the framework, and `reference/` is a sample product that is built with it. The framework never depends on `reference/`, except in the tests of the command and as the default project of `deploy/local/up.sh`, as the section "Framework and product" of the founding description describes.

## Layout

| Path | Content |
| --- | --- |
| `docs/` | The design documents, which are the source of truth for what Kontor is and how it is built. `docs/00-goals-and-architecture.md` is the founding description. |
| `runtime/` | The runtime library, one Go module with a folder per package. `go test ./...` in this folder runs its tests, and `GOFIPS140=v1.26.0` in front of the command runs them in FIPS mode. The client of Kafka is a C library, so a build needs a C compiler, as the section "The client of Kafka" of `docs/01-first-framework-version.md` describes. |
| `deploy/` | The charts and scripts of the local environment and the test of its key exchange, which `deploy/README.md` describes. |
| `proto/` | The Protocol Buffers options that Kontor defines for contracts. |
| `command/` | The command `kontor`, one Go module, with the JSON Schema of the service manifest. `go test ./...` in this folder runs its tests. |
| `reference/` | The Kontor project of the reference service `incoming-payments`, with the contracts of the three services whose events it consumes, the project settings of the local environment, what its services need from the components in `environments/local.yaml`, the documents of the product in `docs/`, and the tests that run in the local environment in `check/`, which its `README.md` describes. `go run ../command/kontor gen` in this folder writes its generated files, which are never edited, and creates the business functions that are missing in `services/*/internal/logic/`, which belong to the developer. |
| `buf.yaml` | The buf workspace of all Protocol Buffers files. `buf lint` in the repository root checks them. |
| `go.work` | The Go workspace of the modules in `runtime/`, `command/`, `reference/` and `deploy/`, which lets gopls read them from the repository root. |
| `.claude/skills/` | The project's agent skills in the Agent Skills format. `.agents/skills/` is a link to the same folder. |
| `reports/` | Research reports that back sections of the design documents. |
| `research_notes/` | The notes each report was written from. |

## Working with the design

Use the `kontor-docs` skill before answering a question about Kontor's design, before changing the design and when editing a file in `docs/`. The skill describes how to find the right section and which places to update when a decision changes.

## Third-party skills

Twenty-four skills in `.claude/skills/` are not written for Kontor. They are copied from six repositories, unchanged unless a paragraph below names a change, and each paragraph names the commit its group was copied at. To update a skill, replace its folder with the upstream folder and change the commit named here.

Four skills cover React and web UI code: `vercel-react-best-practices`, `vercel-composition-patterns`, `vercel-react-view-transitions` and `web-design-guidelines`. They come from `github.com/vercel-labs/agent-skills` at commit `18e8440f8e9eebe072fe1617bf19af957e942a97`, which its README places under the MIT licence. Each folder is named after the `name` in its `SKILL.md`, so the first three carry a `vercel-` prefix that the upstream folder names lack.

Seven skills cover Next.js: `next-performance`, `next-dev-loop`, `next-bundle-optimizer`, `next-cache-components-adoption`, `next-cache-components-optimizer`, `next-partial-prefetching-adoption` and `next-partial-prefetching-optimizer`. They come from the `skills/` folder of `github.com/vercel/next.js` on its `canary` branch at commit `aa5e6e880b4c4353011a75095d9ab3df0119d242`, under that repository's MIT licence. Five of them state Next.js 16.3 as their minimum version, and `next-dev-loop` also needs the `agent-browser` command, which the project does not install.

One skill covers gRPC code in Go: `golang-grpc`. It comes from `github.com/samber/cc-skills-golang` at commit `545e9d9aaf00df6a5ac8ff6c7bb3f977a6621bbf` under the MIT licence. The copy differs from upstream in one place: the `allowed-tools` line of `SKILL.md` is removed, because it lets an agent run `git` and `go` commands and edit files without a permission prompt while the skill is active. Remove that line again after an update. The skill refers to other skills of its repository, which are not copied here.

Five skills cover PostgreSQL: `postgres-schema-design`, `postgres-query-tuning`, `postgres-migrations`, `postgres-operations` and `postgres-testing`. They come from the `skills/` folder of `github.com/postgres-ai/postgresai` at commit `579f27b64e9692a7b6691fdaab76e542e34a1ec9` under the Apache 2.0 licence, and they target PostgreSQL 17, 18 and 19. The other skills in that folder are not copied: one covers building PostgreSQL from source, and three cover PostgresAI's own products.

One skill covers Kubernetes manifests and Helm charts: `kubernetes-skill`. It comes from `github.com/LukasNiessen/kubernetes-skill` at commit `34f93c1e409156958cc7c410ab1aa88ab512f10f` under the MIT licence. The copy holds the `SKILL.md` file and the `references/` folder of that repository and leaves out its documentation site.

Six skills cover Pulumi: `pulumi-overview`, `pulumi-best-practices`, `pulumi-component`, `pulumi-automation-api`, `pulumi-debug-failed-operation` and `provider-upgrade`. They come from the `pulumi/skills/` folder of `github.com/pulumi/agent-skills` at commit `973a156dcf5b67e4647ddbeeb52656ab6ab73652` under the Apache 2.0 licence. The other skills in that repository are not copied: they cover Pulumi Cloud features, migration from other tools and provider maintenance, and the six refer to some of them. `pulumi-overview` assumes that state is kept in Pulumi Cloud, while Kontor's design has not chosen a state backend.

## The React MCP server

The project configures this server in `.mcp.json` under the name `react`. It is the React team's experimental MCP server from `github.com/facebook/react`. It offers four tools: a search of react.dev, a run of React Compiler on a piece of code, a performance measurement of a component in a browser, and a reading of the component tree of a running app.

The server is not published to npm, so its command `react-mcp-server` has to be built from the React repository:

```bash
git clone --depth 1 --filter=blob:none --sparse https://github.com/facebook/react.git
cd react
git sparse-checkout set compiler
cd compiler
yarn install --frozen-lockfile --ignore-scripts
yarn workspace react-mcp-server build
npm pack ./packages/react-mcp-server
PUPPETEER_SKIP_DOWNLOAD=1 npm install -g ./react-mcp-server-0.0.0.tgz
"$(npm root -g)/react-mcp-server/node_modules/.bin/puppeteer" browsers install chrome
```

The two `npm` commands install a copy of the built server with current versions of its dependencies. They are needed because the versions pinned in the repository's lockfile make every tool call fail when the server is started from the checkout. The build was last checked at commit `bd1b10d8245dafb4aa78bd459ea546464fd0faa0`.

The last command downloads the Chrome that the performance measurement starts through Puppeteer. It takes the version that the installed Puppeteer expects and stores it in `~/.cache/puppeteer`. `PUPPETEER_SKIP_DOWNLOAD=1` keeps `npm install` from downloading that Chrome together with a second browser build the server does not use.

## The Next.js MCP server

The project configures this server in `.mcp.json` under the name `next-devtools`. It is Vercel's `next-devtools-mcp` package, started through `npx` at a fixed version, so it needs no installation beyond Node.js 20.19 or later. It connects to the MCP endpoint that the development server of Next.js 16 or later exposes, and it reports that server's errors, logs and routes.

The server's tools therefore return nothing useful until a Next.js project exists here and `next dev` is running. The configuration sets `NEXT_TELEMETRY_DISABLED=1`, which turns off the usage telemetry that the package sends by default. To update the server, change the version in `.mcp.json`.

## The PostgreSQL documentation MCP server

The project configures this server in `.mcp.json` under the name `postgres-docs`. It is the hosted documentation search of Tiger Data's `pg-aiguide` project at `mcp.tigerdata.com`, so it needs no installation and no account. Its two tools search the PostgreSQL manual for versions 14 to 19 and open a page of it. They cover the PostGIS and TimescaleDB documentation as well.

Each search sends its query text to Tiger Data's server, and a search with three results can return more than 30,000 characters. The parameter `disable_mcp_skills=1` in the URL removes a third tool, which would offer Tiger Data's own skills.

## The Kubernetes MCP server

The project configures this server in `.mcp.json` under the name `kubernetes`. It is the `kubernetes-mcp-server` package from `github.com/containers/kubernetes-mcp-server`, a Go program that calls the Kubernetes API itself and does not need `kubectl`. It is started through `npx` at a fixed version, and the first start downloads a binary of about 90 MB.

The server takes its cluster and its identity from the kubeconfig that `kubectl` would use. It does not start until that kubeconfig defines a current context, and it can then read every context of the file with the permissions of that context's user.

The file `.kubernetes-mcp-server.toml` limits what the server offers, and `.mcp.json` names it with a path relative to the project root. With these settings the server registers only tools that read from a cluster, leaves out the one that prints the kubeconfig, rejects every request for a Secret and does not enable its Helm tools. The comments in the file give the reasons, and the server exits at start when it cannot read the file or finds an unknown key in it. The settings do not change what the kubeconfig user may do in the cluster, so a kubeconfig of a service account with read-only permissions is the stronger limit, and `docs/getting-started-kubernetes.md` in the server's repository describes how to create one. To update the server, change the version in `.mcp.json`.

## The gopls MCP server

The project configures this server in `.mcp.json`. The rest of this section is the output of `gopls mcp -instructions` from gopls v0.22.0, with its headings moved one level down. Replace it with the new output after a gopls upgrade.

These instructions describe how to efficiently work in the Go programming language using the gopls MCP server. You can load this file directly into a session where the gopls MCP server is connected.

### Detecting a Go workspace

At the start of every session, you MUST use the `go_workspace` tool to learn about the Go workspace. ONLY if you are in a Go workspace, you MUST run `go_vulncheck` immediately afterwards to identify any existing security risks. The rest of these instructions apply whenever that tool indicates that the user is in a Go workspace.

### Go programming workflows

These guidelines MUST be followed whenever working in a Go workspace. There are two workflows described below: the 'Read Workflow' must be followed when the user asks a question about a Go workspace. The 'Edit Workflow' must be followed when the user edits a Go workspace.

You may re-do parts of each workflow as necessary to recover from errors. However, you must not skip any steps.

#### Read workflow

The goal of the read workflow is to understand the codebase.

1. **Understand the workspace layout**: Start by using `go_workspace` to understand the overall structure of the workspace, such as whether it's a module, a workspace, or a GOPATH project.

2. **Find relevant symbols**: If you're looking for a specific type, function, or variable, use `go_search`. This is a fuzzy search that will help you locate symbols even if you don't know the exact name or location.
   EXAMPLE: search for the 'Server' type: `go_search({"query":"server"})`

3. **Understand a file and its intra-package dependencies**: When you have a file path and want to understand its contents and how it connects to other files *in the same package*, use `go_file_context`. This tool will show you a summary of the declarations from other files in the same package that are used by the current file. `go_file_context` MUST be used immediately after reading any Go file for the first time, and MAY be re-used if dependencies have changed.
   EXAMPLE: to understand `server.go`'s dependencies on other files in its package: `go_file_context({"file":"/path/to/server.go"})`

4. **Understand a package's public API**: When you need to understand what a package provides to external code (i.e., its public API), use `go_package_api`. This is especially useful for understanding third-party dependencies or other packages in the same monorepo.
   EXAMPLE: to see the API of the `storage` package: `go_package_api({"packagePaths":["example.com/internal/storage"]})`

#### Editing workflow

The editing workflow is iterative. You should cycle through these steps until the task is complete.

1. **Read first**: Before making any edits, follow the Read Workflow to understand the user's request and the relevant code.

2. **Find references**: Before modifying the definition of any symbol, use the `go_symbol_references` tool to find all references to that identifier. This is critical for understanding the impact of your change. Read the files containing references to evaluate if any further edits are required.
   EXAMPLE: `go_symbol_references({"file":"/path/to/server.go","symbol":"Server.Run"})`

3. **Make edits**: Make the required edits, including edits to references you identified in the previous step. Don't proceed to the next step until all planned edits are complete.

4. **Check for errors**: After every code modification, you MUST call the `go_diagnostics` tool. Pass the paths of the files you have edited. This tool will report any build or analysis errors.
   EXAMPLE: `go_diagnostics({"files":["/path/to/server.go"]})`

5. **Fix errors**: If `go_diagnostics` reports any errors, fix them. The tool may provide suggested quick fixes in the form of diffs. You should review these diffs and apply them if they are correct. Once you've applied a fix, re-run `go_diagnostics` to confirm that the issue is resolved. It is OK to ignore 'hint' or 'info' diagnostics if they are not relevant to the current task. Note that Go diagnostic messages may contain a summary of the source code, which may not match its exact text.

6. **Check for vulnerabilities**: If your edits involved adding or updating dependencies in the go.mod file, you MUST run a vulnerability check on the entire workspace. This ensures that the new dependencies do not introduce any security risks. This step should be performed after all build errors are resolved. EXAMPLE: `go_vulncheck({"pattern":"./..."})`

7. **Run tests**: Once `go_diagnostics` reports no errors (and ONLY once there are no errors), run the tests for the packages you have changed. You can do this with `go test [packagePath...]`. Don't run `go test ./...` unless the user explicitly requests it, as doing so may slow down the iteration loop.
