import { definePlugin } from '@arcships/rutis'
import type { SessionMethods, SubmitChecks } from '../../npm/plugin.js'
import { partRow } from './part-row.ts'

const part = definePlugin({
  name: 'SubmitCheckFixture',
  inject: ['submitChecks', 'sessionMethods'],
  async apply(ctx) {
    const checks = ctx.use<SubmitChecks>('submitChecks')
    let cancelObserved = false
    let markCancelled: (() => void) | undefined
    const cancelledDone = new Promise<void>(resolve => { markCancelled = resolve })
    await checks.register('fixture', async (request, cancelled) => {
      if (request.entry === 'steer') {
        await cancelled()
        cancelObserved = true
        markCancelled?.()
        return { kind: 'proceed', blocks: [], warnings: [] }
      }
      if (request.entry === 'submit') return { kind: 'block', message: 'foreign check refused' }
      return { kind: 'proceed', blocks: [], warnings: ['foreign check ran'] }
    })
    const methods = ctx.use<SessionMethods>('sessionMethods')
    await methods.register('session.checkfixture', [
      { name: 'session.checkfixture.probe', mutating: false, interruption: 'report', progress: false },
      { name: 'session.checkfixture.probe_cancel', mutating: false, interruption: 'report', progress: false },
    ], async (call) => {
      if (call.method === 'session.checkfixture.probe_cancel') {
        let code: string | null = null
        try {
          await checks.check({ entry: 'steer', branchId: 'main', mode: 'steer' }, () => Promise.resolve())
        } catch (error) {
          code = typeof error === 'object' && error !== null && 'code' in error
            ? String((error as { code: unknown }).code)
            : String(error)
        }
        await cancelledDone
        return { kind: 'value', value: { code, cancelObserved } }
      }
      const cancelled = () => methods.cancelled(call.callId).then(c => { if (!c) return new Promise<void>(() => {}) })
      const value = await checks.check({ entry: 'branch', branchId: 'main', mode: 'queue' }, cancelled)
      return { kind: 'value', value }
    })
  },
})
export default partRow('session', part)
