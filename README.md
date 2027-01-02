# Daft TypeScript - Multimodal DataFrames for text, images, audio and video

Work with tables, images, text, audio and video in the same lazy DataFrame. Define the pipeline in TypeScript, run it in batches on Node.js and search the vectors it produces. This independent implementation follows [Daft’s multimodal model](https://docs.daft.ai/en/stable/modalities/overview/).

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Reuse an export](#reuse-an-export) · [Features](https://github.com/Lakehouse-Typescript/daft-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/daft-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Which two colors are closest to pure blue? Run the [image search example](examples/search.mjs) from the repository root to compare ocean, sky and brick.

```sh
npm ci
npm run demo
```

The demo creates three tiny PNGs in a temporary directory. PyTorch averages the red, green and blue channels of each image. Daft stores those RGB vectors in Lance, then ranks the two closest matches by cosine similarity.

```text
ocean 0.940
sky 0.763
```

Ocean comes closest, followed by sky. To try text search, run `node examples/documents.mjs`. To run a pipeline on workers, try `node examples/ray.mjs`.

To use Daft in another project, install the archive created by `npm pack`.

Daft reads text, Markdown and HTML with the base install. For PDF text and
page extraction, run `npm install unpdf` alongside `daft-typescript`.
`decodeDocument` loads the PDF reader when it sees a PDF or you select
`{ format: "pdf" }`.

## Build a pipeline

- [Group and filter sales](GUIDE.md#query-a-table) with typed expressions.
- [Preview a Parquet dataset](GUIDE.md#preview-a-partitioned-dataset) from object storage.
- [Preview an Arrow IPC file](GUIDE.md#preview-an-arrow-ipc-file) with range reads or [stream batches](GUIDE.md#write-a-stream) to storage or a query engine.
- [Prepare image batches](GUIDE.md#prepare-image-batches) for a model.

## Reuse an export

The [shipment replay](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/shipment-replay.md) saves a versioned object receipt. Use it to reopen the same five shipments after another upload, then compare the SQL result with the vector search.

[DataFrame guide](GUIDE.md) · [Examples](examples) · [Development](GUIDE.md#development)

## Install from source

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { fromRows } from 'daft-typescript'; console.log((await fromRows([{ id: 1 }]).collect()).length)")
```

The frame contains one row, so the last command prints `1`.
