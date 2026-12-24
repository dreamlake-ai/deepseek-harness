import { executeToolFixture } from '@deepseek-ai/dsh-tool-testkit'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import type { ToolCallId } from '@deepseek-ai/dsh-llm'
import { type SessionId } from '@deepseek-ai/dsh-session'
import { createUnpublishedSession, MemorySessionDataService, registerTestAgent } from '@deepseek-ai/dsh-agent-loop-testkit'
import { SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session/types'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime, { TOOL_ABORTED } from '@deepseek-ai/dsh-tools'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { unsupportedModel, provideWorkingDirectoryFixture, unsupportedInbox } from '@deepseek-ai/dsh-agent-loop-testkit'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import { type JobAdmission, type JobAdmissionOutcome, type JobAdmissionPermit, JobError, JobRegistry } from '@deepseek-ai/dsh-jobs'
import type { JobId } from '@deepseek-ai/dsh-jobs'
import * as ToolTasks from '@deepseek-ai/dsh-tool-jobs'
import type { ShellExecution, ShellProcess } from '@deepseek-ai/dsh-shell'
import { LocalBashExecutor } from '@deepseek-ai/dsh-bash-local'
import { SandboxUnavailableError } from '@deepseek-ai/dsh-sandbox'
import LocalSubprocessRuntime from '@deepseek-ai/dsh-subprocess-local'
import * as ToolBash from '@deepseek-ai/dsh-tool-bash'
import { processSources, ringDelta } from '../src/background.ts'
import { renderPromoted } from '../src/render.ts'
import * as BashEnvPlugin from '@deepseek-ai/dsh-shell-env'
import { brandString } from '@deepseek-ai/dsh-brand'

// Readiness polling stays on wall time while a test controls the execution deadline.
const pollingTimeout = setTimeout

/** Empty offset readers for fakes that never produce output. */
const silentReader = { readFrom: (fromByte: number) => ({ text: '', nextOffset: fromByte, lossy: false }) }

const testToolSignal = new AbortController().signal
const spillDir = mkdtempSync(join(tmpdir(), 'dsh-tool-bash-background-spec-'))

/** Job harness with a fast registry pump for tests. */
async function setup() {
  const ctx = new Context()
  provideWorkingDirectoryFixture(ctx)
  await ctx.plugin(MemorySessionDataService)
  await ctx.plugin(SessionProjectionRegistry)
  await ctx.plugin(SystemPrompt)
  await ctx.plugin(ToolRuntime)
  await ctx.plugin(NativeToolRegistry)
  await ctx.plugin(AgentRegistry)
  await ctx.plugin(LocalJobRegistry, { pumpPollMs: 25 })
  await ctx.plugin(ToolTasks)
  await ctx.plugin(LocalSubprocessRuntime)
  ;(ctx.subprocess as LocalSubprocessRuntime).internals = { spillDir }
  await ctx.plugin(BashEnvPlugin)
  await ctx.plugin(LocalBashExecutor, { timeoutMs: 10_000, graceMs: 200 })
  await ctx.plugin(ToolBash)
  return ctx
}

let callCounter = 0
function call(ctx: Context, args: Record<string, unknown>) {
  return executeToolFixture(ctx, {
    signal: testToolSignal,
    callId: brandString<ToolCallId>(`background-call-${++callCounter}`),
    name: 'bash',
    arguments: args,
  })
}

function text(result: { content: { type: string; text?: string }[] }): string {
  return result.content.filter(block => block.type === 'text').map(block => block.text).join('')
}

async function until<T>(read: () => T | undefined, timeoutMs = 5_000): Promise<T> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const value = read()
    if (value !== undefined) return value
    await new Promise(resolve => pollingTimeout(resolve, 20))
  }
  throw new Error('condition not reached before timeout')
}

function retainedText(ctx: Context, id: JobId, caller?: Agent): string {
  return ctx.jobs.readAt(id, 0, caller?.id).chunks.map(chunk => chunk.text).join('')
}

describe('background bash output', () => {
  it('streams a background run into the job ring with live output and settlement', async () => {
    const ctx = await setup()
    const ack = await call(ctx, {
      command: 'printf "line-1\\n"; sleep 0.4; printf "line-2\\n"',
      description: 'test command',
      run_in_background: true,
    })
    expect(text(ack)).toContain('started background job')
    const jobs = ctx.jobs
    const job = jobs.list()[0]
    expect(job).toBeDefined()

    // Live output appears in the ring while the command is still running.
    await until(() => retainedText(ctx, job!.id).includes('line-1') ? true : undefined)
    expect(jobs.get(job!.id).status).toBe('running')

    // Settlement ends the ring with the job; the trailing bytes are drained first.
    await until(() => jobs.get(job!.id).status === 'completed' ? true : undefined)
    expect(jobs.get(job!.id).detail).toBe('exit code: 0')
    expect(retainedText(ctx, job!.id)).toContain('line-2')

    // The model-facing consuming cursor reads the same bytes: observation stole nothing.
    const consumed = jobs.read(job!.id).chunks.map(chunk => chunk.text).join('')
    expect(consumed).toContain('line-1')
    expect(consumed).toContain('line-2')
  })

  it('omits job description when a background bash call omits description', async () => {
    const ctx = await setup()
    const ack = await call(ctx, { command: 'printf "ok\\n"', run_in_background: true })
    expect(text(ack)).toContain('started background job')
    const job = ctx.jobs.list()[0]
    expect(job).toBeDefined()
    expect(job?.label).toBe('printf "ok\\n"')
    expect(job?.description).toBeUndefined()
    await until(() => ctx.jobs.get(job!.id).status === 'completed' ? true : undefined)
  })

  it('a killed background job settles killed with the kill reason merged into its detail', async () => {
    const ctx = await setup()
    await call(ctx, { command: 'sleep 60', description: 'test command', run_in_background: true })
    const jobs = ctx.jobs
    const job = jobs.list()[0]
    jobs.kill(job!.id, undefined, 'test cleanup')
    await until(() => jobs.get(job!.id).status === 'killed' ? true : undefined)
    expect(jobs.get(job!.id).detail).toMatch(/(signal|killed before exit).*; test cleanup$/)
  })

  it('a background spawn failure reaches the model as the stderr note master rendered', async () => {
    const ctx = await setup()
    const started = await call(ctx, {
      command: 'true',
      description: 'test command',
      workdir: '/nonexistent-dsh',
      run_in_background: true,
    })
    expect(text(started)).toMatch(/^started background job bash-[0-9a-f]{16}$/)
    const jobs = ctx.jobs
    const job = jobs.list()[0]
    await until(() => jobs.get(job!.id).status === 'killed' ? true : undefined)
    const read = text(await executeToolFixture(ctx, {
      signal: testToolSignal,
      callId: brandString<ToolCallId>('background-spawn-failure-read'),
      name: 'job_output',
      arguments: { job_id: String(job!.id) },
    }))
    expect(read).toMatch(/^\[stderr\]\nsubprocess failed before reporting an outcome: .*\n\[status: killed, killed before exit\]$/s)
  })

  it('labels stderr chunks with their channel', async () => {
    const ctx = await setup()
    await call(ctx, {
      command: 'echo out-line; echo err-line 1>&2',
      description: 'test command',
      run_in_background: true,
    })
    const jobs = ctx.jobs
    const job = jobs.list()[0]
    await until(() => jobs.get(job!.id).status === 'completed' ? true : undefined)
    const chunks = jobs.readAt(job!.id, 0).chunks
    expect(chunks.find(chunk => chunk.text.includes('out-line'))?.channel).toBe('stdout')
    expect(chunks.find(chunk => chunk.text.includes('err-line'))?.channel).toBe('stderr')
  })
})

describe('processSources', () => {
  it('reads nothing while the process is not spawned yet', () => {
    const [stdout, stderr] = processSources(() => undefined)
    expect(stdout!.channel).toBe('stdout')
    expect(stderr!.channel).toBe('stderr')
    expect(stdout!.read(0)).toEqual({ text: '', nextOffset: 0, lossy: false })
    expect(stderr!.read(3)).toEqual({ text: '', nextOffset: 3, lossy: false })
  })

  it('forwards each read to the matching stream reader at its own offset once the process exists', () => {
    const reads: { channel: string; from: number }[] = []
    const reader = (channel: string, text: string): ShellProcess['observed']['stdout'] => ({
      readFrom: (from: number) => { reads.push({ channel, from }); return { text, nextOffset: from + text.length, lossy: false } },
    })
    const proc: Pick<ShellProcess, 'observed'> = { observed: { stdout: reader('stdout', 'out'), stderr: reader('stderr', 'err!') } }
    const [stdout, stderr] = processSources(() => proc)
    expect(stdout!.read(2)).toEqual({ text: 'out', nextOffset: 5, lossy: false })
    expect(stderr!.read(7)).toEqual({ text: 'err!', nextOffset: 11, lossy: false })
    expect(reads).toEqual([{ channel: 'stdout', from: 2 }, { channel: 'stderr', from: 7 }])
  })

  it("passes a lossy read's spill file through, so the model's notice can name it", () => {
    const proc: Pick<ShellProcess, 'observed'> = {
      observed: {
        stdout: { readFrom: (from: number) => ({ text: '', nextOffset: from, lossy: false }) },
        stderr: { readFrom: (from: number) => ({ text: 'tail', nextOffset: from + 4, lossy: true, spillPath: '/spill/err.log' }) },
      },
    }
    const [, stderr] = processSources(() => proc)
    expect(stderr!.read(0)).toEqual({ text: 'tail', nextOffset: 4, lossy: true, spillPath: '/spill/err.log' })
  })

})

describe('ringDelta', () => {
  it('renders stdout chunks in order and every stderr chunk in one trailing section', () => {
    expect(ringDelta([])).toBe('')
    expect(ringDelta([
      { at: 0, text: 'a\n', channel: 'stdout' },
      { at: 2, text: 'warn\n', channel: 'stderr' },
      { at: 7, text: 'b', channel: 'stdout' },
    ])).toBe('a\nb\n[stderr]\nwarn\n')
    expect(ringDelta([{ at: 0, text: 'only\n', channel: 'stderr' }])).toBe('[stderr]\nonly\n')
  })
})

describe('foreground commands as jobs', () => {
  it('keeps a timed-out foreground command running as its job, handing over the output so far', async ({ task }) => {
    const ctx = await setup()
    const execute = ctx.shell.execute.bind(ctx.shell)
    let execution: ShellExecution | undefined
    const capture = vi.spyOn(ctx.shell, 'execute').mockImplementation(async (spec) => {
      execution = await execute(spec)
      return execution
    })
    try {
      // Process startup can exceed the deadline under load. Deliver the first
      // line before advancing the wait so this case proves the output split.
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
      const pending = call(ctx, {
        command: 'printf "early-output\\n"; sleep 30',
        description: 'test command',
        timeoutMs: 250,
      })
      await until(() => execution?.observed.stdout.readFrom(0).text.includes('early-output') ? true : undefined, task.timeout)
      // The job exists from the start, attached to the foreground wait until timeout promotes it.
      const jobId = ctx.jobs.list()[0]?.id
      expect(jobId).toMatch(/^bash-[0-9a-f]{16}$/)
      expect(ctx.jobs.list()[0]).toMatchObject({
        id: jobId,
        kind: 'bash',
        status: 'running',
        attached: true,
        label: 'printf "early-output\\n"; sleep 30',
        description: 'test command',
      })
      await vi.advanceTimersByTimeAsync(250)
      const result = await pending
      vi.useRealTimers()
      const body = text(result)
      expect(body).toContain('early-output')
      expect(body).toContain(`[still running after 250ms; moved to background job ${jobId}]`)
      expect(body.endsWith(`moved to background job ${jobId}]`)).toBe(true)
      expect(body.indexOf('early-output')).toBeLessThan(body.indexOf('[still running'))

      const jobs = ctx.jobs
      const job = jobs.list()[0]
      expect(job).toMatchObject({ id: jobId, status: 'running' })
      expect(job?.attached).toBeUndefined()
      // The hand-over was one consuming read: the next read repeats nothing.
      expect(jobs.read(job!.id).chunks).toEqual([])
      expect(jobs.kill(job!.id, undefined, 'test cleanup')).toBe('requested')
      await until(() => jobs.get(job!.id).status === 'killed' ? true : undefined)
      // Observers still see the whole stream from offset 0.
      expect(retainedText(ctx, job!.id)).toContain('early-output')
    } finally {
      vi.useRealTimers()
      capture.mockRestore()
      await ctx.fiber.dispose()
    }
  })

  it('a command that finishes within the wait returns the foreground result and leaves no job behind', async () => {
    const ctx = await setup()
    const seen: string[] = []
    ctx.jobs.events.subscribe({ owners: 'all' }, (event) => { seen.push(event.type === 'settled' ? `settled:${String(event.awaited)}` : event.type) })
    const result = await call(ctx, { command: 'printf "done\\n"; printf "warn\\n" >&2', description: 'test command' })
    expect(result.isError).toBe(false)
    if (result.isError) throw new Error('expected a foreground result')
    expect(result.value).toMatchObject({ kind: 'foreground', exitCode: 0, stdout: { text: 'done\n' }, stderr: { text: 'warn\n' } })
    expect(text(result)).toBe('done\n[stderr]\nwarn\n')
    expect(ctx.jobs.list()).toEqual([])
    // Registered at the start, settled while awaited, removed with the result.
    expect(seen.filter(type => type !== 'output')).toEqual(['registered', 'settled:true', 'removed'])
  })

  it('a foreground command stopped from outside the call reports the reason instead of failing', async ({ task }) => {
    const ctx = await setup()
    const pending = call(ctx, { command: 'sleep 30', description: 'test command' })
    const job = await until(() => ctx.jobs.list()[0], task.timeout)
    expect(ctx.jobs.kill(job.id, undefined, 'cancelled by the user')).toBe('requested')
    const result = await pending
    expect(result.isError).toBe(false)
    if (result.isError) throw new Error('expected a foreground result')
    expect(result.value).toMatchObject({ kind: 'foreground', signal: 'SIGTERM', stopped: 'cancelled by the user' })
    expect(text(result)).toBe('(no output)\n[stopped: cancelled by the user]\n[killed by signal: SIGTERM]')
    expect(ctx.jobs.list()).toEqual([])
  })

  it('a command whose start fails reports the failure as an error result and leaves no job behind', async () => {
    const ctx = await setup()
    vi.spyOn(ctx.shell, 'execute').mockRejectedValue(Object.assign(new Error('spawn bash ENOENT'), { code: 'ENOENT' }))
    const result = await call(ctx, { command: 'true', description: 'test command' })
    expect(result).toMatchObject({
      isError: true,
      error: { info: { name: 'SubprocessError', code: 'SUBPROCESS_SPAWN_NOT_FOUND' } },
    })
    expect(text(result)).toBe('Error: cannot start "bash": the program or the working directory does not exist (spawn bash ENOENT)')
    expect(ctx.jobs.list()).toEqual([])
  })

  it('a spawn that fails after the process published reports a coded failure and leaves no job behind', async () => {
    const ctx = await setup()
    const result = await call(ctx, { command: 'true', description: 'test command', workdir: join(spillDir, 'missing-workdir') })
    expect(result).toMatchObject({
      isError: true,
      error: { info: { name: 'SubprocessError', code: 'SUBPROCESS_SPAWN_NOT_FOUND' } },
    })
    expect(ctx.jobs.list()).toEqual([])
  })

  it('a job stopped from outside before its process published reports the stop', async () => {
    const ctx = await setup()
    vi.spyOn(ctx.shell, 'execute').mockImplementation(spec => new Promise((_resolve, reject) => {
      spec.signal?.addEventListener('abort', () => { reject(new Error('preparation stopped')) }, { once: true })
    }))
    const pending = call(ctx, { command: 'ls', description: 'test command' })
    await vi.waitFor(() => { expect(ctx.jobs.list()).toHaveLength(1) })
    ctx.jobs.kill(ctx.jobs.list()[0]!.id, undefined, 'cancelled by the user')
    const result = await pending
    expect(result.isError).toBe(true)
    expect((result.content[0] as { text: string }).text).toBe('Error: preparation stopped; cancelled by the user')
    expect(ctx.jobs.list()).toEqual([])
  })

  it('a coded preparation failure keeps its name and code through the job path', async () => {
    const ctx = await setup()
    vi.spyOn(ctx.shell, 'execute').mockRejectedValue(new SandboxUnavailableError('workspace-write', 'bwrap: setting up uid map: Permission denied'))
    const result = await call(ctx, { command: 'true', description: 'test command' })
    expect(result).toMatchObject({
      isError: true,
      error: { info: { name: 'SandboxUnavailableError', code: 'SANDBOX_UNAVAILABLE' } },
    })
    expect(text(result)).toContain('Runner failure: bwrap: setting up uid map: Permission denied')
    expect(ctx.jobs.list()).toEqual([])
  })

  it('cancelling the call kills its job, waits for it to settle, and reports the structured abort', async ({ task }) => {
    const ctx = await setup()
    const seen: string[] = []
    ctx.jobs.events.subscribe({ owners: 'all' }, (event) => {
      if (event.type === 'settled') seen.push(`settled:${event.job.status}:${event.job.detail ?? ''}:${String(event.awaited)}`)
      else if (event.type !== 'output') seen.push(event.type)
    })
    const controller = new AbortController()
    const pending = executeToolFixture(ctx, {
      signal: controller.signal,
      callId: brandString<ToolCallId>('background-call-aborted'),
      name: 'bash',
      arguments: { command: 'sleep 30', description: 'test command' },
    })
    await until(() => ctx.jobs.list()[0], task.timeout)
    controller.abort()
    const result = await pending
    expect(result.isError).toBe(true)
    expect(result.error).toMatchObject({ message: 'tool call aborted', info: { name: 'AbortError', code: TOOL_ABORTED } })
    // The kill is this call's own: the settlement was awaited (so no notice
    // follows the abort the result already carries) and the record left.
    expect(seen).toEqual(['registered', 'stopping', 'settled:killed:signal: SIGTERM; tool call aborted:true', 'removed'])
    expect(ctx.jobs.list()).toEqual([])
  })

  it('leaves the job listed when its process outlives the abort wait, so a later settlement still notifies', async () => {
    const ctx = await setup()
    let finish: () => void = () => {}
    const stubborn: ShellExecution = {
      status: 'running',
      exitCode: null,
      signal: null,
      done: new Promise<void>((resolve) => { finish = () => { stubborn.status = 'killed'; stubborn.signal = 'SIGKILL'; resolve() } }),
      readOutput: () => ({ delta: '', lossy: false }),
      observed: { stdout: silentReader, stderr: silentReader },
      kill: () => true, // acknowledges the request but takes its time
      result: () => Promise.reject(new Error('foreground projection unused')),
    }
    vi.spyOn(ctx.shell, 'execute').mockResolvedValue(stubborn)
    const controller = new AbortController()
    const pending = executeToolFixture(ctx, {
      signal: controller.signal,
      callId: brandString<ToolCallId>('background-call-aborted-slow-kill'),
      name: 'bash',
      arguments: { command: 'sleep 30', description: 'test command', timeoutMs: 100 },
    })
    const job = await until(() => ctx.jobs.list()[0])
    expect(job.attached).toBe(true)
    const detached: string[] = []
    ctx.jobs.events.subscribe({ owners: 'all' }, (event) => {
      if (event.type === 'detached') detached.push(event.job.id)
    })
    controller.abort()
    const result = await pending
    expect(result.isError).toBe(true)
    const lingering = ctx.jobs.get(job.id)
    expect(lingering.status).toBe('stopping')
    expect(lingering.attached).toBeUndefined()
    expect(detached).toEqual([job.id])
    const listed = await executeToolFixture(ctx, {
      signal: testToolSignal,
      callId: brandString<ToolCallId>('background-call-aborted-slow-kill-list'),
      name: 'job_list',
      arguments: {},
    })
    expect(listed.isError).toBe(false)
    expect(text(listed)).toContain(job.id)
    finish()
    await until(() => ctx.jobs.get(job.id).status === 'killed' ? true : undefined)
  })

  it('a wait that expires before the process spawned ends as the preparation timeout, not a hand-over', async () => {
    const ctx = await setup()
    // Preparation that only ends with the job's own cancellation.
    vi.spyOn(ctx.shell, 'execute').mockImplementation(spec => new Promise((_resolve, reject) => {
      spec.signal?.addEventListener('abort', () => { reject(new Error('fixture preparation aborted')) }, { once: true })
    }))
    const result = await call(ctx, { command: 'sleep 30', description: 'test command', timeoutMs: 250 })
    expect(result.isError).toBe(false)
    if (result.isError) throw new Error('expected a foreground result')
    expect(result.value).toMatchObject({ kind: 'foreground', exitCode: null, signal: null, timedOut: true, aborted: false, timeoutMs: 250 })
    expect(text(result)).toBe('(no output)\n[timed out after 250ms]\n[exit code: null]')
    expect(ctx.jobs.list()).toEqual([])
  })

  it('registers the job under the calling agent so it is fenced to its session', async () => {
    const ctx = await setup()
    const ownerId = brandString<SessionId>('promote-owner')
    const owner: Agent = {
      id: ownerId,
      options: {},
      session: await createUnpublishedSession(ctx, {
        id: ownerId, header: { version: SESSION_FORMAT_VERSION, id: ownerId, createdAt: 0, cwd: process.cwd(), isSeeded: false },
      }),
      model: unsupportedModel(),
      inbox: unsupportedInbox(),
      status: 'idle',
      ctx,
      send: () => {},
      followup: () => {},
      wake: () => {},
      steer: () => {},
      inject: () => {},
      cancel: () => {},
      runMaintenance: task => task(new AbortController().signal),
      whenIdle: () => Promise.resolve(),
    }
    registerTestAgent(ctx, owner)
    const result = await executeToolFixture(ctx, {
      signal: testToolSignal,
      callId: brandString<ToolCallId>('background-promote-owned'),
      name: 'bash',
      arguments: { command: 'printf "held\\n"; sleep 30', description: 'test command', timeoutMs: 250 },
      agent: owner,
    })
    expect(text(result)).toContain('moved to background job')
    const owned = ctx.jobs
    const job = owned.list(owner.id)[0]
    expect(job).toBeDefined()
    expect(job!.owner).toBe(owner.id)
    expect(() => ctx.jobs.readAt(job!.id, 0)).toThrow(/belongs to another session/)
    expect(owned.kill(job!.id, owner.id, 'test cleanup')).toBe('requested')
    await until(() => owned.get(job!.id, owner.id).status === 'killed' ? true : undefined)
  })

  it('runs under the deadline kill when the registry refuses the job at its start', async () => {
    const ctx = await setup()
    const warn = vi.spyOn(ctx.logger, 'warn').mockImplementation(() => {})
    // Saturate the per-owner admission budget with unowned running jobs.
    const limit = 10
    const settlers: Array<(outcome: { status: 'killed' }) => void> = []
    for (let i = 0; i < limit; i++) {
      ctx.jobs.start({
        kind: 'bash',
        label: `filler-${i}`,
        run: () => {
          let settle!: (outcome: { status: 'killed' }) => void
          const done = new Promise<{ status: 'killed' }>((resolve) => { settle = resolve })
          settlers.push(settle)
          return { cancel: () => { settle({ status: 'killed' }) }, done }
        },
      })
    }
    const result = await call(ctx, {
      command: 'sleep 30',
      description: 'test command',
      timeoutMs: 250,
    })
    const body = text(result)
    expect(body).toContain('[timed out after 250ms]')
    expect(body).not.toContain('moved to background job')
    expect(warn.mock.calls.map(args => String(args[0])).join('\n')).toContain('job registration refused')
    expect(ctx.jobs.list()).toHaveLength(limit)
    for (const settle of settlers) settle({ status: 'killed' })
  })

  it('keeps the plain timeout kill when keeping timed-out commands is configured off', async () => {
    const ctx = new Context()
    provideWorkingDirectoryFixture(ctx)
    await ctx.plugin(PersistedSessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AgentRegistry)
    await ctx.plugin(LocalJobRegistry, { pumpPollMs: 25 })
    await ctx.plugin(ToolTasks)
    await ctx.plugin(LocalSubprocessRuntime)
    ;(ctx.subprocess as LocalSubprocessRuntime).internals = { spillDir }
    await ctx.plugin(BashEnvPlugin)
    await ctx.plugin(LocalBashExecutor, { timeoutMs: 10_000, graceMs: 200 })
    await ctx.plugin(ToolBash, { promoteOnTimeout: false })
    const seen: string[] = []
    ctx.jobs.events.subscribe({ owners: 'all' }, (event) => { seen.push(event.type) })
    const result = await call(ctx, { command: 'sleep 30', description: 'test command', timeoutMs: 250 })
    expect(text(result)).toContain('[timed out after 250ms]')
    expect(ctx.jobs.list()).toEqual([])
    expect(seen).toEqual([])
    const parameters = JSON.stringify(ctx.tools.get('bash')?.parameters)
    expect(parameters).not.toContain('moves to the background')
    expect(parameters).toContain('run_in_background')
  })

  it('advertises the hand-over semantics in the timeout parameter', async () => {
    const ctx = await setup()
    const tool = ctx.tools.get('bash')
    expect(JSON.stringify(tool?.parameters)).toContain('moves to the background as a job instead of being killed')
  })
})

describe('renderPromoted', () => {
  it('pins the promoted text with and without pre-promotion output', () => {
    expect(renderPromoted({ jobId: 'bash-7', timeoutMs: 120_000, output: '' })).toBe(
      '[still running after 120000ms; moved to background job bash-7]',
    )
    // A partial line gains the separating newline exactly once.
    expect(renderPromoted({ jobId: 'bash-7', timeoutMs: 250, output: 'partial' }))
      .toContain('partial\n[still running after 250ms; moved to background job bash-7]')
    expect(renderPromoted({ jobId: 'bash-7', timeoutMs: 250, output: 'line\n' }))
      .toContain('line\n[still running after 250ms')
  })
})

describe('owned background output', () => {
  it('fences an owned background run under the owning session', async () => {
    const ctx = await setup()
    const ownerId = brandString<SessionId>('background-owner')
    const owner: Agent = {
      id: ownerId,
      options: {},
      session: await createUnpublishedSession(ctx, {
        id: ownerId, header: { version: SESSION_FORMAT_VERSION, id: ownerId, createdAt: 0, cwd: process.cwd(), isSeeded: false },
      }),
      model: unsupportedModel(),
      inbox: unsupportedInbox(),
      status: 'idle',
      ctx,
      send: () => {},
      followup: () => {},
      wake: () => {},
      steer: () => {},
      inject: () => {},
      cancel: () => {},
      runMaintenance: task => task(new AbortController().signal),
      whenIdle: () => Promise.resolve(),
    }
    registerTestAgent(ctx, owner)
    await executeToolFixture(ctx, {
      signal: testToolSignal,
      callId: brandString<ToolCallId>('background-owned-1'),
      name: 'bash',
      arguments: { command: 'echo owned', description: 'test command', run_in_background: true },
      agent: owner,
    })
    const owned = ctx.jobs
    const job = owned.list(owner.id)[0]
    expect(job).toBeDefined()
    expect(job!.owner).toBe(owner.id)
    await until(() => owned.get(job!.id, owner.id).status === 'completed' ? true : undefined)
    expect(() => retainedText(ctx, job!.id)).toThrow(/belongs to another session/)
    await until(() => retainedText(ctx, job!.id, owner).includes('owned') ? true : undefined)
  })
})


describe('awaited producer admission', () => {
  it.each(['JOB_LIMIT_REACHED', 'JOB_CONTROLLER_UNAVAILABLE'] as const)(
    'falls back once only for classified ordinary %s refusal', async (code) => {
      const ctx = await setup()
      const execute = vi.spyOn(ctx.shell, 'execute')
      const admitted = vi.spyOn(ctx.jobs, 'startAdmitted').mockRejectedValue(
        new JobError('ordinary capacity refusal', code, { ordinaryNoEffect: true }))
      try {
        const result = await call(ctx, { command: 'printf generated', timeoutMs: 250 })
        expect(result.isError).toBe(false)
        expect(admitted).toHaveBeenCalledTimes(1)
        expect(execute).toHaveBeenCalledTimes(1)
        expect(execute.mock.calls[0]![0].onExpiry).toBe('kill')
      } finally { vi.restoreAllMocks(); await ctx.fiber.dispose() }
    })

  it.each(['unclassified-limit', 'unclassified-controller', 'managed', 'unknown', 'custom'] as const)(
    'does not fall back for %s admission failure', async (kind) => {
      const ctx = await setup()
      const execute = vi.spyOn(ctx.shell, 'execute')
      const codes = { 'unclassified-limit': 'JOB_LIMIT_REACHED', 'unclassified-controller': 'JOB_CONTROLLER_UNAVAILABLE',
        managed: 'JOB_ADMISSION_REFUSED', unknown: 'JOB_START_UNKNOWN', custom: 'JOB_ADMISSION_UNAVAILABLE' } as const
      const fail = new JobError('refused', codes[kind])
      const admitted = vi.spyOn(ctx.jobs, 'startAdmitted')
      if (kind === 'custom') admitted.mockImplementation((spec, signal) => JobRegistry.prototype.startAdmitted.call(ctx.jobs, spec, signal))
      else admitted.mockRejectedValue(fail)
      try {
        const result = await call(ctx, { command: 'printf generated' })
        expect(result.isError).toBe(true)
        expect(admitted).toHaveBeenCalledTimes(1)
        expect(execute).not.toHaveBeenCalled()
      } finally { vi.restoreAllMocks(); await ctx.fiber.dispose() }
    })

  it.each([false, true])('awaits admission before effects (explicit background: %s)', async (background) => {
    const ctx = await setup()
    const execute = vi.spyOn(ctx.shell, 'execute')
    const release = Promise.withResolvers<undefined>()
    const original = ctx.jobs.startAdmitted.bind(ctx.jobs)
    const admitted = vi.spyOn(ctx.jobs, 'startAdmitted').mockImplementation(async (spec, signal) => {
      await release.promise
      return original(spec, signal)
    })
    try {
      const pending = call(ctx, { command: 'printf generated', run_in_background: background })
      await vi.waitFor(() => expect(admitted).toHaveBeenCalledTimes(1))
      expect(execute).not.toHaveBeenCalled()
      expect(ctx.jobs.list()).toEqual([])
      release.resolve(undefined)
      const result = await pending
      expect(result.isError).toBe(false)
      await vi.waitFor(() => expect(execute).toHaveBeenCalledTimes(1))
    } finally { release.resolve(undefined); vi.restoreAllMocks(); await ctx.fiber.dispose() }
  })

  it('rejects late abort before ordinary fallback even with a classified refusal', async () => {
    const ctx = await setup()
    const execute = vi.spyOn(ctx.shell, 'execute')
    const abort = new AbortController(), release = Promise.withResolvers<undefined>()
    const admitted = vi.spyOn(ctx.jobs, 'startAdmitted').mockImplementation(async () => {
      await release.promise
      throw new JobError('ordinary capacity refusal', 'JOB_LIMIT_REACHED', { ordinaryNoEffect: true })
    })
    try {
      const pending = executeToolFixture(ctx, { name: 'bash', arguments: { command: 'printf generated' },
        callId: brandString<ToolCallId>('late-admission-abort'), signal: abort.signal })
      await vi.waitFor(() => expect(admitted).toHaveBeenCalledTimes(1))
      abort.abort(); release.resolve(undefined)
      expect((await pending).isError).toBe(true)
      expect(execute).not.toHaveBeenCalled()
    } finally { release.resolve(undefined); vi.restoreAllMocks(); await ctx.fiber.dispose() }
  })

  it('does not resend after the starter took effect and admission lost its result', async () => {
    const ctx = await setup()
    const execute = vi.spyOn(ctx.shell, 'execute')
    const original = ctx.jobs.startAdmitted.bind(ctx.jobs)
    vi.spyOn(ctx.jobs, 'startAdmitted').mockImplementation(async (spec, signal) => {
      await original(spec, signal)
      throw new JobError('started but reply lost', 'JOB_START_UNKNOWN')
    })
    try {
      expect((await call(ctx, { command: 'printf generated' })).isError).toBe(true)
      await vi.waitFor(() => expect(execute).toHaveBeenCalledTimes(1))
      expect(execute.mock.calls[0]![0].onExpiry).toBe('none')
    } finally { vi.restoreAllMocks(); await ctx.fiber.dispose() }
  })
})


describe('managed shell admission and collection', () => {
  async function managed() {
    const ctx = await setup(), id = brandString<SessionId>('managed-shell-owner')
    const owner: Agent = { id, options: {}, session: await createUnpublishedSession(ctx, { id }),
      ctx, model: unsupportedModel(), inbox: unsupportedInbox(), status: 'idle',
      send() {}, followup() {}, wake() {}, steer() {}, inject() {}, cancel() {},
      runMaintenance: task => task(new AbortController().signal), whenIdle: () => Promise.resolve() }
    await registerTestAgent(ctx, owner)
    const release = Promise.withResolvers<JobAdmissionPermit>()
    const outcomes: JobAdmissionOutcome[] = []
    const collection = vi.fn<JobAdmission['trackCollection']>(request => ({
      receipt: Promise.resolve({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId }),
    }))
    const port: JobAdmission = {
      admit: vi.fn(async () => release.promise),
      refuseCompletion: request => ({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId }),
      publishCompletion: async request => ({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId }),
      trackCollection: collection,
    }
    ctx.jobs.attachAdmission(owner, port)
    const permit: JobAdmissionPermit = { run: start => start(), complete: (outcome) => { outcomes.push(outcome) } }
    const invoke = (signal: AbortSignal, args: Record<string, unknown> = {}) => executeToolFixture(ctx, {
      name: 'bash', agent: owner, signal, callId: brandString<ToolCallId>('managed-shell-call'),
      arguments: { command: 'printf managed', ...args },
    })
    return { ctx, owner, port, release, outcomes, collection, permit, invoke }
  }

  it.each(['allow', 'refuse', 'abort', 'after-start'] as const)('holds actual owner admission through %s', async (mode) => {
    const f = await managed(), abort = new AbortController()
    const execute = vi.spyOn(f.ctx.shell, 'execute')
    try {
      const pending = f.invoke(abort.signal)
      await vi.waitFor(() => expect(f.port.admit).toHaveBeenCalledTimes(1))
      expect(execute).not.toHaveBeenCalled()
      if (mode === 'abort') abort.abort()
      if (mode === 'after-start') f.permit.run = (start) => { start(); throw new Error('after starter') }
      if (mode === 'refuse') f.release.reject(new JobError('ACK refused', 'JOB_ADMISSION_REFUSED'))
      else f.release.resolve(f.permit)
      const result = await pending
      expect(result.isError).toBe(mode !== 'allow')
      expect(execute).toHaveBeenCalledTimes(mode === 'allow' || mode === 'after-start' ? 1 : 0)
      expect(f.outcomes[0]?.state).toBe(mode === 'after-start' ? 'unknown' : mode === 'allow' ? 'started' : mode === 'abort' ? 'not-started' : undefined)
      const outcome = f.outcomes[0]
      if (outcome && outcome.state !== 'not-started') await outcome.execution?.joined
    } finally { f.release.resolve(f.permit); vi.restoreAllMocks(); await f.ctx.fiber.dispose() }
  })

  it('registers exact collection before removal without awaiting its future tool result', async () => {
    const f = await managed(), held = Promise.withResolvers<Awaited<ReturnType<JobAdmission['trackCollection']>['receipt']>>()
    f.collection.mockImplementation((request) => {
      expect(f.ctx.jobs.get(request.id, f.owner.id).status).not.toBe('running')
      return { receipt: held.promise }
    })
    const remove = vi.spyOn(f.ctx.jobs, 'remove')
    try {
      f.release.resolve(f.permit)
      const result = await f.invoke(new AbortController().signal)
      expect(result.isError).toBe(false)
      expect(f.collection).toHaveBeenCalledTimes(1)
      const [request, call] = f.collection.mock.calls[0]!
      expect(request.owner).toBe(f.owner)
      expect(call).toEqual({ callId: 'managed-shell-call', rootCallId: 'managed-shell-call' })
      expect(f.collection.mock.invocationCallOrder[0]).toBeLessThan(remove.mock.invocationCallOrder[0]!)
      expect(f.ctx.jobs.list(f.owner.id)).toEqual([])
      held.resolve({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId })
    } finally {
      const request = f.collection.mock.calls[0]?.[0]
      if (request) held.resolve({ state: 'unresolved', id: request.id, completionMessageId: request.completionMessageId })
      vi.restoreAllMocks()
      await f.ctx.fiber.dispose()
    }
  })

  it('does not collect promoted partial output', async () => {
    const f = await managed()
    try {
      f.release.resolve(f.permit)
      const result = await f.invoke(new AbortController().signal, { command: 'sleep 30', timeoutMs: 50 })
      expect(result.isError).toBe(false)
      expect(text(result)).toContain('moved to background job')
      expect(f.collection).not.toHaveBeenCalled()
      const [job] = f.ctx.jobs.list(f.owner.id)
      expect(job?.attached).toBeUndefined()
      f.ctx.jobs.kill(job!.id, f.owner.id, 'generated cleanup')
      const outcome = f.outcomes[0]
      if (outcome && outcome.state !== 'not-started') await outcome.execution?.joined
    } finally { await f.ctx.fiber.dispose() }
  })
})
