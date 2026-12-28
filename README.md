# Daft TypeScript — Multimodal DataFrames and vector search

Process tables, images, text, audio and video with lazy DataFrames in Node.js. This independent implementation follows [Daft’s multimodal model](https://docs.daft.ai/en/stable/modalities/overview/). Build a query in TypeScript, run it in batches and search the resulting embeddings.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/daft-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/daft-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the checkout, run the [image search example](examples/search.mjs).

```sh
npm ci
npm run demo
```

The demo creates three small PNGs in a temporary directory. A PyTorch batch computes mean RGB values, then Lance stores the vectors. Searching for pure blue returns the two nearest colors with their cosine similarity scores.

```text
ocean 0.940
sky 0.763
```

Run `node examples/documents.mjs` for text or `node examples/ray.mjs` for worker execution. To use Daft in a separate project, install the archive produced by `npm pack`.

## Build a pipeline

- [Group and filter sales](GUIDE.md#query-a-table) with typed expressions.
- [Preview a Parquet dataset](GUIDE.md#preview-a-partitioned-dataset) from object storage.
- [Prepare image batches](GUIDE.md#prepare-image-batches) for a model.

[DataFrame guide](GUIDE.md) · [Examples](examples) · [Development](GUIDE.md#development)
