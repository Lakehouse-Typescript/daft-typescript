import {
  DataFrame,
  fromQueryResult,
  fromQueryStream,
  type QueryResult,
  type QueryStream,
  type Row,
} from "daft-typescript";

interface Order {
  id: bigint;
  item: string | null;
}
declare const result: QueryResult<Order>;
const orders: Promise<Order[]> = DataFrame.fromQueryResult(result).collect();
const positions: Promise<{ id: bigint }[]> = fromQueryResult({
  columns: [{ name: "id", type: "bigint" }],
  rows: [[1n]],
} as const).collect();
declare const stream: (options: {
  signal?: AbortSignal;
}) => Promise<QueryStream<Order>>;
const records: Promise<Order[]> = fromQueryStream(stream).collect();
declare const cursor: QueryStream<readonly [bigint, string | null]>;
const tuples: Promise<Row[]> = fromQueryStream(async () => cursor).collect();
export { orders, positions, records, tuples };

const lines = fromQueryResult({
  columns: ["sku", { name: "units" }],
  rows: [
    ["tea", 3],
    ["coffee", null],
  ],
});
const typed: Promise<{ sku: string; units: number | null }[]> = lines.collect();
// @ts-expect-error A tuple column keeps its own value type.
const wrong: Promise<{ units: string }[]> = lines.collect();
declare const choice: "id" | "order_id";
const variable = fromQueryResult({ columns: [choice], rows: [[1n]] });
// @ts-expect-error The selected label depends on the caller.
const required: Promise<{ id: bigint }[]> = variable.collect();
void [typed, wrong, required];

declare const labels: readonly ["id"] | readonly ["order_id"];
const alternate = fromQueryResult({ columns: labels, rows: [[1n]] });
const empty = fromQueryResult({ columns: ["id"], rows: [] });
// @ts-expect-error Only one of these two labels exists at runtime.
const both: Promise<{ id: bigint; order_id: bigint }[]> = alternate.collect();
// @ts-expect-error Empty input leaves the column value type open.
const inferred: Promise<{ id: bigint }[]> = empty.collect();
void [both, inferred];

const mixed = fromQueryResult({
  columns: ["sku", { name: choice }],
  rows: [["tea", 1n]],
});
const sku: Promise<{ sku: string }[]> = mixed.collect();
// @ts-expect-error The identifier label is chosen at runtime.
const uncertain: Promise<{ id: bigint }[]> = mixed.collect();
void [sku, uncertain];

declare const keyName: `order_${number}`;
const patterned = fromQueryResult({ columns: [keyName], rows: [[1n]] });
// @ts-expect-error The suffix is chosen at runtime.
const first: bigint = (await patterned.collect())[0]!.order_1;
void first;

const candidate: bigint | undefined = (await mixed.collect())[0]!.id;
const possible: bigint | undefined = (await patterned.collect())[0]!.order_1;
declare const selection: ("sku" | "units")[];
const subset = (await lines.select(selection).collect())[0]!;
const amount: number | null | undefined = subset.units;
// @ts-expect-error The list might contain just sku.
const always: number | null = subset.units;
const prefix: string = (await lines.select("sku", ...selection).collect())[0]!
  .sku;
const projected: bigint = (await mixed.select("id").collect())[0]!.id;
declare const named: QueryStream<
  readonly [number, boolean],
  readonly ["x", { readonly name: "y" }]
>;
const pair = (await fromQueryStream(async () => named).collect())[0]!;
const y: boolean = pair.y;
// @ts-expect-error The first slot is a number.
const mismatched: boolean = pair.x;
const streamed = fromQueryStream(() => ({
  columns: ["id", "status"],
  rows: (async function* () {
    yield [1n, null] as const;
    yield [2n, "paid"] as const;
  })(),
}));
const saved: Promise<{ id: bigint; status: string | null }[]> =
  streamed.collect();
// @ts-expect-error Only the status column accepts text.
const wrongId: Promise<{ id: string }[]> = streamed.collect();
void [
  candidate,
  possible,
  amount,
  always,
  prefix,
  projected,
  y,
  mismatched,
  saved,
  wrongId,
];

const suffix = (await lines.select([...selection, "sku"]).collect())[0]!;
const tail: string = suffix.sku;
// @ts-expect-error The list preceding sku can be empty.
const rest: number | null = suffix.units;
void [tail, rest];

const columnar = fromQueryStream(() => ({
  columns: [{ name: "id" }, { name: "item" }],
  batches: (async function* () {
    yield {
      rowCount: 1,
      vectors: [{ get: () => 1n }, { get: (): string | null => null }] as const,
    };
  })(),
}));
const columnarOrders: Promise<Order[]> = columnar.collect();
// @ts-expect-error The id vector supplies bigint values.
const wrongVector: Promise<{ id: string }[]> = columnar.collect();
void [columnarOrders, wrongVector];
