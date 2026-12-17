import * as Context from "../../Context.ts"
import * as Effect from "../../Effect.ts"
import type { EntityAddress } from "../EntityAddress.ts"
import type { ShardId } from "../ShardId.ts"

const entityKey = (address: EntityAddress): string =>
  `entity:${address.entityType}:${address.entityId}:${address.shardId.toString()}`

const shardKey = (shardId: ShardId): string => `shard:${shardId.toString()}`

const entityTypeKey = (entityType: string): string => `type:${entityType}`

/**
 * Entity, shard, and entity type teardowns in progress on one `Sharding`
 * instance. Interrupts caused by these teardowns are transient, so persisted
 * requests made from inside them are not cancelled.
 *
 * @internal
 */
export class ActiveTeardowns {
  private readonly counts = new Map<string, number>()

  private acquire(key: string): void {
    this.counts.set(key, (this.counts.get(key) ?? 0) + 1)
  }

  private release(key: string): void {
    const n = this.counts.get(key)
    if (n === undefined) return
    if (n <= 1) this.counts.delete(key)
    else this.counts.set(key, n - 1)
  }

  private around<A, E, R>(key: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
    return Effect.suspend(() => {
      this.acquire(key)
      return Effect.ensuring(effect, Effect.sync(() => this.release(key)))
    })
  }

  acquireEntity(address: EntityAddress): void {
    this.acquire(entityKey(address))
  }

  releaseEntity(address: EntityAddress): void {
    this.release(entityKey(address))
  }

  acquireEntityType(entityType: string): void {
    this.acquire(entityTypeKey(entityType))
  }

  releaseEntityType(entityType: string): void {
    this.release(entityTypeKey(entityType))
  }

  aroundEntity<A, E, R>(address: EntityAddress, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
    return this.around(entityKey(address), effect)
  }

  aroundShard<A, E, R>(shardId: ShardId, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
    return this.around(shardKey(shardId), effect)
  }

  aroundEntityType<A, E, R>(entityType: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
    return this.around(entityTypeKey(entityType), effect)
  }

  isActive(address: EntityAddress): boolean {
    return this.counts.has(entityKey(address)) ||
      this.counts.has(shardKey(address.shardId)) ||
      this.counts.has(entityTypeKey(address.entityType))
  }

  isShardActive(shardId: ShardId): boolean {
    return this.counts.has(shardKey(shardId))
  }
}

/**
 * Reports whether the teardown of the entity or singleton running the current
 * fiber is in progress. It is bound to the `Sharding` instance that runs the
 * caller, so a client acquired from another instance still classifies the
 * caller's interrupts by the caller's own teardowns.
 *
 * @internal
 */
export const CallerTeardown = Context.Service<() => boolean>("effect/cluster/CallerTeardown")

/**
 * Binds the teardown check of a nested entity or singleton. The check of the
 * enclosing caller is kept, as its teardown also stops the nested one.
 *
 * @internal
 */
export const addCallerTeardown = <R>(context: Context.Context<R>, isActive: () => boolean): Context.Context<R> => {
  const enclosing = Context.getOrUndefined(context, CallerTeardown)
  return Context.add(context, CallerTeardown, enclosing ? () => isActive() || enclosing() : isActive)
}

/**
 * Supplies the teardowns tracked by a `Sharding` instance. Each instance
 * creates its own when this is absent.
 *
 * @internal
 */
export const CurrentActiveTeardowns = Context.Service<ActiveTeardowns>("effect/cluster/ActiveTeardowns")
