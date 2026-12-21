# How it works

Automerge is implemented as a Rust library which provides a low level key/value
interface to the CRDT data structure. In order to expose this in JavaScript we
do two things:

1. We compile the Rust code to WebAssembly with a thin JavaScript binding
   around it. This is implemented in the rust codebase in `../rust/automerge-wasm`
2. We implement a higher level, more idiomatic JavaScript API which exposes the
   automerge document as a POJO using JavaScript proxies. This is the code
   implemented in this directory.

Due to the complexity of WebAssembly loading we have to do some fiddly things
to handle loading WebAssembly in different environments. This is taken care of
with a combination of subpath exports in `package.json` and the platform
specific entry points in `src/entrypoints/*`. Read the rest of this document
for more details.

## Building and testing

If you just want to build and test the package you need to do this:

```
npm install
npm run build
npm test
```

The wasm build requires the nightly Rust toolchain plus the `rust-src`
component, since we rebuild std with the unwind panic runtime so Rust panics
surface as JS exceptions instead of aborting the WASM module:

```
rustup toolchain install nightly --profile minimal \
  --component rust-src --target wasm32-unknown-unknown
```

The build also passes `-C llvm-args=-wasm-use-legacy-eh`. Current nightlies
otherwise emit modern (`exnref`) exception handling; legacy EH lets
wasm-bindgen provide its `WebAssembly.JSTag` polyfill on runtimes such as Node
20 that do not provide `JSTag` natively. `WASM_TOOLCHAIN` can select a specific
nightly when a reproducible build is required. Environments without rustup can
set `WASM_CARGO` to a Cargo executable that already selects the required
nightly; the repository's Nix flake uses this mechanism.

Any time you change the rust code in `../rust/*` you'll need to re-run the
`npm run build` command.

Read on to understand what the `build` step is doing.

## Checking the public API surface

The public API is the set of values and types that consumers can reach through
the package entry point (`src/index.ts`, built to `dist/index.d.ts`). It is easy
to change this surface by accident - for example to add a method whose return
type is used but never re-exported, so callers can call the method but cannot
name its type. We guard against this with [API Extractor](https://api-extractor.com/).

API Extractor reads `dist/index.d.ts`, walks the entire reachable public API,
and writes a report of it to `etc/automerge.api.md`, which is committed to git.
CI (`scripts/ci/js_tests`, via `npm run api-check`) regenerates the report and
fails if it differs from the committed one. So any change to the public surface
- a new export, a changed signature, a newly re-exported type - is caught and
has to be acknowledged in review.

The relevant files are:

- `config/api-extractor.json` - the configuration.
- `etc/automerge.api.md` - the committed report. This is the source of truth
  that CI diffs against, and should be reviewed when changes are made to it.
- `temp/` - scratch space API Extractor writes the freshly generated report to
  before diffing. It is git-ignored.

### Everyday workflow

`api-check` runs against the built `dist`, so build first:

```
npm run build
npm run api-check     # verify the surface matches etc/automerge.api.md (what CI runs)
```

When you intentionally change the public API, regenerate the report and commit
it alongside your change:

```
npm run api-update    # rewrites etc/automerge.api.md
git add etc/automerge.api.md
```

If `api-check` fails in CI it means the committed report is stale: run
`npm run api-update`, review the diff, and commit it.

### Documentation comments

Every public item - each export, and each member of an exported class,
interface or object type - must have a TSDoc comment. API Extractor reports a
missing one as `ae-undocumented`, and `api-check` fails. Comments are also
parsed as [TSDoc](https://tsdoc.org/), and malformed ones fail the check too.
The usual mistakes:

- `@param name - description`: the hyphen is required, and dotted names such
  as `@param opts.foo` are not supported (describe the field under `opts`).
- A literal `{` or `}` must be escaped (`\{`) or put in backticks.
- `{@link foo}` must name something exported from the entry point
  (`ae-unresolved-link`).

TypeDoc's own tags (`@hidden`, `@group`, ...) are declared in `tsdoc.json`,
which extends `typedoc/tsdoc.json`.

Types that come from the wasm layer (`src/wasm_types.d.ts`) are generated, so
document them where they are written: `../rust/automerge-wasm/src/types.d.ts`.
wasm-bindgen copies that file, comments included, into the generated output.

### Forgotten exports

API Extractor also flags "forgotten exports": types that are reachable through
the public API but are not themselves exported from the entry point, so callers
can use them but cannot name them. They are recorded in `etc/automerge.api.md`
next to the item that leaks them, for example:

```
// Warning: (ae-forgotten-export) The symbol "API_2" needs to be exported by the entry point index.d.ts
```

A `_2` suffix means the leaked type clashes with an exported type of the same
name, usually because the wasm layer declares its own version of it.

Two are expected: `API_2` and `Automerge`, the raw wasm module that `use()`
takes and the backend that `getBackend()` returns. Exporting either one would
publish the whole low-level wasm API. Because of them `ae-forgotten-export`
stays a warning instead of an error. Any new one still changes the report and
so fails `api-check`. Fix it by exporting the type (add it to the
`export type { ... }` block in `src/implementation.ts`), or by keeping the
type out of the public signature. Marking the leaking item `@internal` does not
silence the warning.

Note: API Extractor bundles its own TypeScript, which may be older than the one
this package uses. When that happens it prints a "newer than the bundled
compiler engine" notice and analyses with the bundled version. This is expected
and harmless.

## Packaging the WebAssembly

The `automerge-wasm` rust code uses `wasm-bindgen` to produce a WebAssembly
file plus a javascript wrapper which handles the complications of passing
objects across the WebAssembly/JavaScript boundary efficienty. `wasm-bindgen`
actually produces an entire NPM package which you can publish and depend on, we
used to do that but we don't do it any more. Instead we copy the generated
WebAssembly and it's JavaScript wrapper into this directory in the
`src/wasm_bindgen_output` directory. This is done by the `scripts/build.mjs`
script.

Why do we do this? The main reason is that we want to be flexible about how
the WebAssembly file is loaded. `wasm-bindgen` assumes that there will be some
kind of bundler in the picture which will take care of loading the WebAssembly
but in practice people want to use Automerge in all sorts of environments and
they don't always have a bundler available. What we aim to do is provide a
package which works with bundlers when they are available but provides fallback
options. We achieve this using [subpath exports](https://nodejs.org/api/packages.html#subpath-exports).

### Conditional exports

[!NOTE]
This is a brief note about how conditional exports work, feel free to skip it
if you already know.

Subpath exports are specified in the `exports` field of `package.json`. This
object maps paths to files in the package. For example:

```json
{
    ...
    exports: {
        ".": "./dist/index.js",
        "./nested": "./dist/nested/index.js"
    }
    ...
}
```

Would mean that `import * from "<package>"` would resolve to `./dist/index.js`
and `import * from "<package>/nested"` would resolve to `./dist/nested/index.js`.

Subpath exports can be "conditional", this means that instead of a simple map
from path to file, you can have a two level map from "condition" to path to
file. For example:

```json
{
    ...
    exports: {
        ".": {
            "node": {
                ".": "./dist/node/index.js",
                "./nested": "./dist/node/nested/index.js"
            },
            "browser": {
                ".": "./dist/node/index.js",
                "./nested": "./dist/node/nested/index.js"
            }
        }
    }
    ...
}
```

The `"node"` and `"browser"` keys are the conditions. These are reasonably
well supported by the various module loaders in the ecosystem. The example here
would mean that if you are in `node` then `import * from "<package>/nested"`
would resolve to `./dist/node/nested/index.js` but if you are in the browser it
would resolve to `./dist/browser/nested/index.js`. We can use this to provide
different implementations of the same module for different environments.

### Automerge's subpath exports

Our objective is to provide conditional exports which do the following:

- If you are using a bundler which supports WebAssembly (e.g. Webpack) then
  import the webassembly file as an ES module and allow the bundler to handle
  initializing it
- If you are in node or a cloudflare worker, directly import the WebAssembly
  file as these platforms support WebAssembly as modules
- Otherwise, provide an alternative import which allows you to load the
  WebAssembly yourself.

We need to do this in a manner which allows libraries to depend on automerge
without forcing their users into any particular initialization strategy. We
can do this with conditional exports on the "." path.

To allow the client to choose their own initialization strategy we also provide
a `/slim` subpath export. This export only includes the javascript code and
allows the user to figure out how to load the WebAssembly themselves. This is
also the path which libraries should depend on.

Finally, we also want to make it easy for the user to obtain the WebAssembly
file from this package, so we expose two subpath exports, one which provides
the WebAssembly file directly and another which exposes a base64 encoded
version of it.

Altogether then we have the following exports:

- `/`: The full package with WebAssembly initialization
- `/slim`: Only the JavaScript code, no WebAssembly initialization
- `/automerge.wasm`: The WebAssembly file
- `/automerge.wasm.base64`: The WebAssembly file as a module with a single
  export which is a base64 encoded string

These subpath exports are then mapped - using conditional exports - to platform
specific files in the `src/entrypoints` directory. For example, here are the
mappings for the `"."` export:

```json
  "exports": {
    ".": {
      "types": "./dist/index.d.ts",
      "workerd": {
        "import": "./dist/mjs/entrypoints/fullfat_workerd.js",
        "require": "./dist/cjs/fullfat_base64.cjs"
      },
      "node": {
        "import": "./dist/mjs/entrypoints/fullfat_node.js",
        "require": "./dist/cjs/fullfat_node.cjs"
      },
      "browser": {
        "import": "./dist/mjs/entrypoints/fullfat_bundler.js",
        "require": "./dist/cjs/fullfat_base64.cjs"
      },
      "import": "./dist/mjs/entrypoints/fullfat_base64.js",
      "require": "./dist/cjs/fullfat_base64.cjs"
    },
    ...
  }
```

### Testing

All of this packaging magic is quite fragile, it depends a lot on the various
module loader conventions. In order to make sure that this stuff continues to
work we have a test suite which builds a package for each (subpath, platform)
combination and tests that the package loads the WebAssembly correctly. This
is implemented in `./packaging_tests/run.mjs`.

### `getrandom` support

The rust code relies on the
[`getrandom`](https://docs.rs/getrandom/latest/getrandom/) crate to provide random
number generation. In JavaScript this in turn depends on the WebCrypto API being
available. For most platforms this is the case, however, there is a little
complexity in Node 18.

Node 18 doesn't support the WebCrypto API by default, but it can be accessed either
by enabling the `--experimental-global-webcrypto` flag or by calling `require("crypto")`.
For a long time `automerge-wasm` was using `getrandom` version `0.2.3` which contains
a polyfill that checks if the code is running inside a CommonJS module in Node and
if so uses `require("crypto")` to access the WebCrypto API. This meant that if you
were using Node 18 with CommonJS modules then `automerge` would work fine. ESM modules
have to enable the `--experimental-global-webcrypto` flag to make automerge work.

`getrandom` has since removed the polyfill. We don't want to break code which was
previously working without a major version bump though, so we add this polyfill to
our own codebase. We do this by prepending some code to the generated `.cjs`
file which is used in the node CommonJS environment. This code checks if we are
in node 18 and if so polyfills `globalThis.crypto` with the `node:crypto`
module. This prepending is achieved in the `javascript/build.mjs` script in a
function called `prependWebcryptoPolyfill`.

This unfortunately requires some slightly more complicated testing to make sure
it continues to work. `scripts/ci/node_18_packaging_test` runs the
`node_cjs_fullfat` test when Node 18 is active, or uses `fnm` to select Node 18.
The `nix run .#ci-node18-packaging-test` entry point supplies Node 18 directly.
