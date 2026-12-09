import { definePlugin } from '@arcships/rutis'
import type { EventHub, EventHubErrorThrown, EventHubPublishRequest } from '../../npm/plugin.js'

const source = 'tsproducer'
const type = 'tsproducer.ping'
const id = 'ts-1'

function expectError(error: unknown, code: EventHubErrorThrown['code']): void {
  const failure = error as Partial<EventHubErrorThrown>
  if (
    failure?.name !== 'EventHubError' ||
    failure?.code !== code ||
    failure?.data?.code !== code ||
    typeof failure?.data?.message !== 'string'
  ) {
    throw new Error(`expected EventHubError(${code}), got ${JSON.stringify(failure)}`)
  }
}

export default definePlugin({
  name: 'EventHubProducerFixture',
  inject: ['eventHub'],
  provides: {},
  async apply(ctx) {
    const hub = ctx.use<EventHub>('eventHub')
    const declare = () => hub.declare({
      source,
      guide: 'The TypeScript fixture source: `tsproducer.ping` says the producer works.',
      types: [{ type, description: 'A ping from the TypeScript fixture', mode: 'queue' }],
    })
    await declare()

    const listedSources = await hub.sources()
    if (!listedSources.sources.some(entry => entry.source === source)) {
      throw new Error(`declared source ${source} missing from eventHub.sources()`)
    }

    try {
      await hub.unsubscribe({ sessionId: 'ts-missing-session', subscriptionId: 'sub_missing' })
      throw new Error('expected subscription_unknown')
    } catch (error) {
      expectError(error, 'subscription_unknown')
    }

    try {
      await hub.subscribe({
        origin: 'client',
        types: [`${source}.missing`],
        target: { sessionId: 'ts-missing-session' },
      })
      throw new Error('expected unknown_type')
    } catch (error) {
      expectError(error, 'unknown_type')
    }

    const existing = await hub.list({})
    const existingSub = existing.subscriptions.find(sub => sub.types.includes(`${source}.*`))
    if (existingSub) {
      const created = await hub.subscribe({
        origin: 'client',
        types: [type],
        match: { tag: 'probe' },
        target: {
          sessionId: existingSub.target.sessionId,
          branchId: existingSub.target.branchId,
        },
        mode: 'append',
      })
      const sessionSubs = await hub.list({ sessionId: existingSub.target.sessionId })
      if (!sessionSubs.subscriptions.some(sub => sub.id === created.subscriptionId)) {
        throw new Error(`created subscription ${created.subscriptionId} missing from list()`)
      }
      await hub.unsubscribe({
        sessionId: existingSub.target.sessionId,
        subscriptionId: created.subscriptionId,
      })
    }

    const request: EventHubPublishRequest = { source, type, id, body: 'hello from TypeScript' }
    try {
      await hub.publish(request)
    } catch (error) {
      const failure = error as EventHubErrorThrown
      if (failure.code !== 'unknown_source') throw failure
      await declare()
      await hub.publish(request)
    }
  },
})
