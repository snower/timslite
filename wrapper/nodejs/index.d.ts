/* eslint-disable */

export interface StoreConfig {
  flushIntervalMs?: number
  idleTimeoutMs?: number
  dataSegmentSize?: number | bigint
  indexSegmentSize?: number | bigint
  initialDataSegmentSize?: number | bigint
  initialIndexSegmentSize?: number | bigint
  compressLevel?: number
  compressType?: 0 | 1
  cacheMaxMemory?: number | bigint
  cacheIdleTimeoutMs?: number
  retentionCheckHour?: number
  enableBackgroundThread?: boolean
  enableJournal?: boolean
  readOnly?: boolean | null
}

export interface CreateDatasetOptions {
  dataSegmentSize?: number | bigint
  indexSegmentSize?: number | bigint
  initialDataSegmentSize?: number | bigint
  initialIndexSegmentSize?: number | bigint
  compressLevel?: number
  compressType?: 0 | 1
  indexContinuous?: boolean
  retentionWindow?: number | bigint
  timestampUnitsPerSeconds?: number | bigint
  indexDataSize?: number
  indexReservedSize?: number | bigint
  enableJournal?: boolean
}

export interface QueueConsumerOptions {
  runningExpiredSeconds?: number
  maxRetryCount?: number
}

export interface QueueConsumerInfo {
  groupName: string
  runningExpiredSeconds: number
  maxRetryCount: number
}

export interface QueueConsumerPendingEntry {
  timestamp: bigint
  startTime: bigint
  status: number
  retryCount: number
}

export interface QueueConsumerState {
  processedTs: bigint
  pendingEntries: QueueConsumerPendingEntry[]
}

export interface QueueConsumerInspectResult {
  info: QueueConsumerInfo
  state: QueueConsumerState
}

export interface DataSetInfo {
  name: string
  datasetType: string
  baseDir: string
  identifier: bigint
  dataSize: bigint
  indexSize: bigint
  initialDataSize: bigint
  initialIndexSize: bigint
  compressType: number
  compressLevel: number
  indexContinuous: number
  retentionWindow: bigint
  timestampUnitsPerSeconds: bigint
  indexDataSize: number
  enableJournal: boolean
  createTime: bigint
}

export interface DataSetState {
  latestWrittenTimestamp: bigint | null
  openDataSegments: number
  dataSegments: number
  totalRecordCount: bigint
  totalDataSize: bigint
  totalUncompressedSize: bigint
  totalInvalidRecordCount: bigint
  minTimestamp: bigint | null
  maxTimestamp: bigint | null
  openIndexSegments: number
  indexSegments: number
  pendingIndexEntries: number
  baseTimestamp: bigint | null
  readOnly: boolean
  hasBlockCache: boolean
  hasJournal: boolean
  hasQueue: boolean
  queueConsumerGroups: number
}

export interface DataSetInspectResult {
  info: DataSetInfo
  state: DataSetState
}

export interface TickResult {
  executedTasks: number
  nextDelayMs: number
}

export interface JournalIndexInfo {
  timestamp: bigint
  blockOffset: bigint
  inBlockOffset: number
}

export type IndexFilterValue =
  | number
  | bigint
  | IndexFilterValue[]
  | IndexFilter

export interface IndexFilter {
  [key: string]: IndexFilterValue
}

export class CompiledIndexFilter {}

export type IndexStructValue = number | bigint

export class CompiledIndexStruct {
  encode(values: ReadonlyArray<IndexStructValue>): Buffer
  decode(indexData: Buffer): IndexStructValue[]
}

export class Store {
  static open(dataDir: string, config?: StoreConfig): Store
  close(): void
  createDataset(name: string, datasetType: string, options?: CreateDatasetOptions): void
  openDataset(name: string, datasetType: string): Dataset
  openDatasetByIdentifier(identifier: number | bigint): Dataset
  dropDataset(name: string, datasetType: string): void
  openQueue(dataset: Dataset): Queue
  openJournalQueue(): JournalQueue
  journalLatestSequence(): bigint | null
  journalRead(sequence: number | bigint): [bigint, Buffer] | null
  journalQuery(startSequence: number | bigint, endSequence: number | bigint): Array<[bigint, Buffer]>
  readJournalSourceRecord(identifier: number | bigint, indexInfo: JournalIndexInfo): [bigint, Buffer]
  tickBackgroundTasks(): TickResult
  nextBackgroundDelay(): number
  getDatasetNames(): string[]
  getDatasetTypes(name: string): string[]
  inspectDataset(name: string, datasetType: string): DataSetInspectResult
  readonly closed: boolean
  readonly readOnly: boolean
}

export class Dataset {
  write(timestamp: number | bigint, data: Buffer | Uint8Array): void
  writeWithIndexData(timestamp: bigint, data: Buffer | Uint8Array, indexData: Buffer | Uint8Array): void
  writeNow(data: Buffer | Uint8Array): void
  writeNowWithIndexData(data: Buffer | Uint8Array, indexData: Buffer | Uint8Array): void
  append(timestamp: number | bigint, data: Buffer | Uint8Array): void
  appendWithIndexData(timestamp: bigint, data: Buffer | Uint8Array, indexData: Buffer | Uint8Array): void
  appendNow(data: Buffer | Uint8Array): void
  appendNowWithIndexData(data: Buffer | Uint8Array, indexData: Buffer | Uint8Array): void
  writeIndexData(timestamp: bigint, indexDataOffset: number | bigint, indexData: Buffer | Uint8Array): void
  delete(timestamp: number | bigint): void
  read(timestamp: number | bigint): [bigint, Buffer] | null
  readWithIndexData(timestamp: bigint): [bigint, Buffer, Buffer] | null
  readLatest(): [bigint, Buffer] | null
  readLatestWithIndexData(): [bigint, Buffer, Buffer] | null
  readIndexData(timestamp: bigint): [bigint, Buffer] | null
  readLatestIndexData(): [bigint, Buffer] | null
  readExist(timestamp: number | bigint): boolean
  readLength(timestamp: number | bigint): number | null
  readWithIndexFilter(timestamp: number | bigint, indexFilter: CompiledIndexFilter): [bigint, Buffer] | null
  readLatestWithIndexFilter(indexFilter: CompiledIndexFilter): [bigint, Buffer] | null
  readExistWithIndexFilter(timestamp: number | bigint, indexFilter: CompiledIndexFilter): boolean
  readLengthWithIndexFilter(timestamp: number | bigint, indexFilter: CompiledIndexFilter): number | null
  count(startTs: number | bigint, endTs: number | bigint): number
  countWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): number
  countByPeriod(startTs: bigint, endTs: bigint, period: bigint): Array<[bigint, number]>
  countByPeriodWithIndexFilter(startTs: bigint, endTs: bigint, period: bigint, indexFilter: CompiledIndexFilter): Array<[bigint, number]>
  query(startTs: number | bigint, endTs: number | bigint): QueryIterator
  queryAll(startTs: number | bigint, endTs: number | bigint): Array<[bigint, Buffer]>
  queryExist(startTs: number | bigint, endTs: number | bigint): Buffer
  queryLength(startTs: number | bigint, endTs: number | bigint): QueryLengthIterator
  queryLengthAll(startTs: number | bigint, endTs: number | bigint): Array<[bigint, number]>
  compileIndexFilter(indexFilter: IndexFilter): CompiledIndexFilter
  compileIndexStruct(format: string): CompiledIndexStruct
  queryWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): QueryIterator
  queryAllWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): Array<[bigint, Buffer]>
  queryExistWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): Buffer
  queryLengthWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): QueryLengthIterator
  queryLengthAllWithIndexFilter(startTs: number | bigint, endTs: number | bigint, indexFilter: CompiledIndexFilter): Array<[bigint, number]>
  openDictionary(name: string): DatasetDictionary
  flush(): void
  close(): void
  inspect(): DataSetInspectResult
  readonly id: bigint
  readonly identifier: bigint
  readonly dataDir: string
  readonly latestTimestamp: bigint | null
  readonly closed: boolean
}

export class DatasetDictionary {
  keyIdentifier(key: string): number
  listKeys(): string[]
}

export class QueryIterator implements Iterable<[bigint, Buffer]> {
  [Symbol.iterator](): QueryIterator
  next(): IteratorResult<[bigint, Buffer]>
  reverse(): this
  skip(count: number): this
  collectAll(): Array<[bigint, Buffer]>
  collectTake(count: number): Array<[bigint, Buffer]>
}

export class QueryLengthIterator implements Iterable<[bigint, number]> {
  [Symbol.iterator](): QueryLengthIterator
  next(): IteratorResult<[bigint, number]>
  reverse(): this
  skip(count: number): this
  collectAll(): Array<[bigint, number]>
  collectTake(count: number): Array<[bigint, number]>
}

export class Queue {
  push(data: Buffer | Uint8Array): bigint
  openConsumer(groupName: string, options?: QueueConsumerOptions): QueueConsumer
  getConsumerGroupNames(): string[]
  dropConsumer(groupName: string): void
  close(): void
}

export class QueueConsumer {
  poll(timeoutMs?: number): Promise<[bigint, Buffer] | null>
  pollSync(timeoutMs?: number): [bigint, Buffer] | null
  ack(timestamp: number | bigint): void
  flush(): void
  close(): void
  inspect(): QueueConsumerInspectResult
  pollCallback(callback: (() => void) | null): void
}

export class JournalQueue {
  openConsumer(groupName: string, options?: QueueConsumerOptions): JournalQueueConsumer
  close(): void
}

export class JournalQueueConsumer {
  poll(timeoutMs?: number): Promise<[bigint, Buffer] | null>
  pollSync(timeoutMs?: number): [bigint, Buffer] | null
  ack(sequence: number | bigint): void
  pollCallback(callback: (() => void) | null): void
}

export function version(): string
