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
const positions: Promise<Row[]> = fromQueryResult({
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
