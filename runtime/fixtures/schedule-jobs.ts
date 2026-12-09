import { definePlugin } from '@arcships/rutis'
import type { PluginFiles, ScheduleJobs, SchedulerErrorThrown } from '../../npm/plugin.js'

function expectError(error: unknown, code: SchedulerErrorThrown['code']): void {
  const failure = error as Partial<SchedulerErrorThrown>
  if (
    failure?.name !== 'SchedulerError' ||
    failure?.code !== code ||
    failure?.data?.code !== code ||
    typeof failure?.data?.message !== 'string'
  ) {
    throw new Error(`expected SchedulerError(${code}), got ${JSON.stringify(failure)}`)
  }
}

export default definePlugin({
  name: 'ScheduleJobsFixture',
  inject: ['scheduleJobs', 'pluginFiles'],
  provides: {},
  async apply(ctx) {
    const jobs = ctx.use<ScheduleJobs>('scheduleJobs')
    const files = ctx.use<PluginFiles>('pluginFiles')
    const never = () => new Promise<void>(() => {})
    const caller = { sessionId: 'ts-session', branchId: 'main' }

    const created = await jobs.create({
      caller,
      name: 'ts-job',
      schedule: { at: '2030-01-01T00:00:00Z' },
      prompt: 'check from ts',
    })
    const jobId = created.job.id
    if (typeof jobId !== 'string' || created.job.name !== 'ts-job') {
      throw new Error(`unexpected create reply: ${JSON.stringify(created)}`)
    }

    const fetched = await jobs.get({ jobId }, never)
    if (fetched.job.id !== jobId) {
      throw new Error(`unexpected get reply: ${JSON.stringify(fetched)}`)
    }

    const listed = await jobs.list({}, never)
    if (!listed.launch_model_overrides || !listed.jobs.some(entry => entry.id === jobId)) {
      throw new Error(`unexpected list reply: ${JSON.stringify(listed)}`)
    }

    const updated = await jobs.update({ jobId, name: 'ts-job-updated' })
    if (updated.job.name !== 'ts-job-updated') {
      throw new Error(`unexpected update reply: ${JSON.stringify(updated)}`)
    }

    const disabled = await jobs.setEnabled({ jobId, enabled: false })
    if (disabled.job.enabled !== false) {
      throw new Error(`unexpected setEnabled reply: ${JSON.stringify(disabled)}`)
    }

    const run = await jobs.runNow({ jobId })
    if (typeof run.run_id !== 'string' || run.job_id !== jobId) {
      throw new Error(`unexpected runNow reply: ${JSON.stringify(run)}`)
    }

    const history = await jobs.history({ jobId }, never)
    if (history.runs.length < 1 || !history.runs.some(entry => entry.run_id === run.run_id)) {
      throw new Error(`unexpected history reply: ${JSON.stringify(history)}`)
    }

    try {
      await jobs.update({ jobId: 'missing', name: 'gone' })
      throw new Error('expected schedule_not_found')
    } catch (error) {
      expectError(error, 'schedule_not_found')
    }

    await files.withLock({ name: 'scheduler/runs.json' }, async () => {
      try {
        await jobs.list({}, () => Promise.resolve())
        throw new Error('expected cancelled')
      } catch (error) {
        expectError(error, 'cancelled')
      }
      return { value: null }
    })

    const removed = await jobs.delete({ jobId })
    if (removed.job_id !== jobId) {
      throw new Error(`unexpected delete reply: ${JSON.stringify(removed)}`)
    }

    await jobs.create({
      caller,
      name: 'ts-verified',
      schedule: { at: '2099-01-01T00:00:00Z' },
      prompt: 'done',
      enabled: false,
    })
  },
})
