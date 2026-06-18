# super-duper-bassoon


# Agentic CI Failure Analysis System — Technical Design Document

**Author:** Terence (Principal Platform/SRE Engineer)  
**Status:** Reference — Implemented  
**Domain:** Developer Experience / Platform Engineering  
**Stack:** Kotlin, Ktor, Kotlin Coroutines, LLM4J / OpenAI HTTP client, ChromaDB, Slack API

---

## Problem Statement

Engineering organizations at scale face a compounding support burden: as CI/CD adoption deepens, build failure rates grow proportionally, and triage becomes a bottleneck owned by a small platform team. At the time of design, the median triage time for CI failures was **45 minutes**, driven by three recurring failure modes:

1. **Tribal knowledge lock-in** — root cause patterns existed only in engineers' heads or Slack history, not in a queryable form.
2. **Escalation over-reliance** — engineers defaulted to pinging the platform team for failures that had known, documented fixes.
3. **No feedback loop** — every resolved failure was a fresh investigation with no accumulation of institutional memory.

The goal was to make CI failure diagnosis a **self-service capability**: engineers diagnose and resolve build failures autonomously, without escalating to the platform team.

---

## Goals & Non-Goals

### Goals
- Reduce mean CI failure triage time from 45 minutes to under 10 minutes.
- Reduce inbound platform team support requests caused by CI failures by ≥30%.
- Provide structured root-cause output (not just raw log excerpts) with actionable remediation steps.
- Accumulate institutional knowledge from each resolved failure into a reusable corpus.
- Surface resolution output where engineers already work: Slack and PR comments.

### Non-Goals
- Automated remediation (auto-merging fixes, restarting jobs) — human-in-the-loop required for destructive actions.
- Coverage of runtime/production incidents — scope is CI build failures only.
- Replacing the platform team's judgment for novel failure classes not yet in the corpus.
- Multi-tenant SaaS deployment — designed for internal platform use within a single org.

---

## Background & Context

### Existing System State
At the time of design, CI failure handling was entirely manual:
- Engineers copy-pasted log output into Slack, tagged `#platform-help`, and waited.
- The platform team triaged freeform, re-derived root cause from scratch each time.
- No structured failure taxonomy existed; categorization was ad hoc.

### Prior Art & Constraints
- The build system ran on a combination of Gradle (JVM services) and GitHub Actions.
- The team had existing familiarity with Kotlin and Ktor; the platform team's existing tooling (Gradle plugins, build observability) was already JVM-native, making Kotlin the natural fit for co-location and shared data models.
- Deployment target was a containerized internal service; no GPU inference — all LLM calls via API.
- ChromaDB was selected as the vector store for operational simplicity (embedded mode for MVP, persistent mode for production).

---

## Proposed Design

### High-Level Architecture

```
[CI/CD Pipeline]
      │  build failure webhook (POST)
      ▼

      │  auth · rate-limit · payload validation
      │  async task enqueue
      ▼
[Job Queue (async)]
      │
      ▼
[ReAct Agent Loop] ◄────────────────────────┐
      │  Reason → Act → Observe → Reason     │ loop (max N turns)
      │                                       │
      ├──[Tool: Log Parser]                   │
      │      Extract error class, stack trace │
      │      Identify flaky vs deterministic  │
      │                                       │
      ├──[Tool: Similarity Search]            │
      │      Embed failure signature          │
      │      ChromaDB top-k lookup ──────────►[ChromaDB]
      │      Return past resolutions          │  failure embeddings
      │                                       │  fix history
      ├──[Tool: Build Graph Analyzer]         │  runbook links
      │      Parse Gradle/GH Actions graph    │
      │      Identify upstream dep failures   │
      │                                       │
      └──[Tool: Runbook Lookup]               │
             Query remediation playbooks      │
             Match by error class             │
                                              │
                          (observations) ─────┘
      │
      ▼
[Resolution Output]
      │  Root cause classification
      │  Confidence score
      │  Step-by-step remediation
      │
      ├──► Slack message (targeted engineer DM or #build-failures channel)
      └──► PR comment (via GitHub API)
```

---

### Key Components

#### 1. Ktor Gateway
**Responsibility:** Receive CI webhook events, authenticate, validate payload schema, and dispatch work asynchronously.

**Key design decisions:**
- Synchronous webhook acknowledgment (HTTP 202) within 200ms; all heavy work dispatched to a coroutine-backed channel.
- JWT-based auth on incoming webhooks via Ktor's `Authentication` plugin (`jwt` provider).
- Payload normalization: translates GitHub Actions, Jenkins, and custom CI payloads into a canonical `FailureEvent` data class using kotlinx.serialization.
- Rate limiting per-repo via a token-bucket implementation backed by an in-memory `ConcurrentHashMap`; configurable via `application.conf`.

```kotlin
@Serializable
data class FailureEvent(
    val repo: String,
    val branch: String,
    val commitSha: String,
    val jobName: String,
    val stepName: String,
    val logUrl: String,
    val rawLog: String,             // truncated to first 50KB at ingestion
    val triggeredAt: Instant,
    val triggeringUser: String? = null
)

// Ktor route
fun Route.webhookRoutes(queue: FailureEventQueue) {
    authenticate("ci-jwt") {
        post("/webhook/ci-failure") {
            val event = call.receive<FailureEvent>()
            queue.enqueue(event)
            call.respond(HttpStatusCode.Accepted)
        }
    }
}
```

#### 2. Job Queue (Kotlin Coroutines Channel)
**Responsibility:** Decouple webhook reception from agent execution. Provides backpressure, retry semantics, and bounded concurrency.

- In MVP: `Channel<FailureEvent>(capacity = Channel.BUFFERED)` processed by a fixed-size coroutine pool launched in a `CoroutineScope(Dispatchers.IO)`. Lightweight and zero-dependency.
- In production: channel backed by persistent broker (Redis Streams via Lettuce) for durability across restarts and multi-replica worker scaling.
- Concurrency ceiling enforced via a `Semaphore(permits = MAX_CONCURRENT_AGENTS)` — prevents LLM API saturation.
- Exponential backoff retry (max 3 attempts) on transient LLM API failures before escalating to `NEEDS_HUMAN`.

```kotlin
class FailureEventQueue(
    private val scope: CoroutineScope,
    private val agentRunner: AgentRunner,
    private val concurrency: Int = 4
) {
    private val channel = Channel<FailureEvent>(capacity = 128)
    private val semaphore = Semaphore(concurrency)

    init {
        repeat(concurrency) {
            scope.launch {
                for (event in channel) {
                    semaphore.withPermit {
                        agentRunner.run(event)
                    }
                }
            }
        }
    }

    suspend fun enqueue(event: FailureEvent) = channel.send(event)
}
```

#### 3. ReAct Agent Loop (Kotlin)
**Responsibility:** Core reasoning engine. Implements the ReAct (Reasoning + Acting) pattern to iteratively diagnose a failure. Custom implementation — no LangChain dependency; LLM calls made directly via the OpenAI HTTP API using Ktor's `HttpClient`.

**Design rationale for custom loop vs. LangChain:**
No mature JVM-native LangChain equivalent existed at implementation time. A custom ReAct loop in Kotlin is ~150 lines, is fully inspectable, and avoids the Python interop overhead. The ReAct protocol (structured scratchpad + tool dispatch) is well-specified enough to implement directly.

```kotlin
sealed interface AgentAction {
    data class ToolCall(val tool: String, val input: String) : AgentAction
    data class FinalAnswer(val diagnosis: Diagnosis, val confidence: Double) : AgentAction
    data object NeedsHuman : AgentAction
}

class ReactAgentLoop(
    private val llmClient: LlmClient,
    private val tools: Map<String, AgentTool>,
    private val maxTurns: Int = 8,
    private val confidenceThreshold: Double = 0.72
) {
    suspend fun run(event: FailureEvent): AgentResult {
        val scratchpad = mutableListOf<String>()
        var turns = 0

        while (turns < maxTurns) {
            val prompt = buildPrompt(event, scratchpad)
            val response = llmClient.complete(prompt)
            val action = parseAction(response)

            when (action) {
                is AgentAction.ToolCall -> {
                    val tool = tools[action.tool]
                        ?: return AgentResult.Escalate("Unknown tool: ${action.tool}")
                    val observation = tool.invoke(action.input)
                    scratchpad += "Thought: ${response}\nAction: ${action.tool}[${action.input}]\nObservation: $observation"
                    turns++
                }
                is AgentAction.FinalAnswer -> {
                    return if (action.confidence >= confidenceThreshold)
                        AgentResult.Resolved(action.diagnosis, scratchpad)
                    else
                        AgentResult.Escalate("Low confidence: ${action.confidence}", scratchpad)
                }
                is AgentAction.NeedsHuman -> return AgentResult.Escalate("Agent requested human", scratchpad)
            }
        }
        return AgentResult.Escalate("Max turns ($maxTurns) reached", scratchpad)
    }
}
```

**System prompt (passed as first message in each LLM call):**
```
You are a CI failure triage expert. Given a build failure event, your goal is to:
1. Identify the root cause category (test failure, dependency resolution, flaky infrastructure, config error, etc.)
2. Find similar past failures and their resolutions
3. Analyze the dependency chain if relevant
4. Produce a structured diagnosis with actionable remediation steps

Respond in one of three formats:
  Thought: <reasoning>
  Action: tool_name[input]

  Thought: <reasoning>
  Final Answer: <JSON diagnosis block>

  Thought: <reasoning>
  Needs Human: <reason>

Use your tools iteratively. Always reason before acting. Cite the evidence behind each conclusion.
```

**Loop mechanics:**
- Max turns: 8 (prevents runaway cost on novel failures)
- Termination: Agent emits a `FinalAnswer` with structured `Diagnosis` when confident, or `NeedsHuman` when confidence is below threshold.
- Confidence threshold: ≥0.72 required to auto-deliver resolution; below that, escalation path activates.
- Coroutine-native: every LLM call and tool invocation is `suspend fun`, keeping the loop non-blocking on the IO dispatcher.

#### 4. Tool Layer

Tools are defined via a sealed interface contract, making the tool registry fully type-safe and testable in isolation:

```kotlin
fun interface AgentTool {
    suspend fun invoke(input: String): String
}
```

| Tool | Input | Output |
|---|---|---|
| `log_parser` | Raw log text | Structured error: type, message, stack trace, flakiness signal |
| `similarity_search` | Error signature string | Top-k past failures + resolutions from ChromaDB |
| `build_graph_analyzer` | Repo + commit SHA | Upstream dependency failures; Gradle task graph path |
| `runbook_lookup` | Error class + repo | Matching runbook entries with remediation steps |

**`log_parser` detail:**
- Regex + heuristic extraction for common error classes (OOM, missing dep, test assertion, network timeout).
- Flakiness detection: checks if same job passed in last N runs on same commit via GitHub API.
- Implemented as a pure function; no I/O, trivially unit-tested.

**`similarity_search` detail:**
- Embeds the error signature via OpenAI embeddings API (Ktor `HttpClient` call).
- Queries ChromaDB REST API with `n_results=5`, metadata filter by `repo`.
- Returns ranked results with similarity score, past resolution text, and resolution author.

**Tool registration:**
```kotlin
val tools: Map<String, AgentTool> = mapOf(
    "log_parser"          to LogParserTool(flakinessMatcher),
    "similarity_search"   to SimilaritySearchTool(chromaClient, embedClient),
    "build_graph_analyzer" to BuildGraphTool(gradleToolingApi),
    "runbook_lookup"      to RunbookTool(confluenceClient)
)
```

#### 5. ChromaDB Knowledge Store
**Responsibility:** Persist failure embeddings and resolutions as a searchable vector corpus.

**Schema (per document):**
```json
{
  "id": "failure-sha256-of-signature",
  "embedding": [...],
  "document": "<error signature text>",
  "metadata": {
    "repo": "org/repo-name",
    "error_class": "gradle_dependency_resolution",
    "resolution_summary": "Cleared local Gradle cache; bumped Spring Boot from 3.1.0 to 3.1.2",
    "resolution_author": "jsmith",
    "resolved_at": "2024-11-15T09:31:00Z",
    "triage_time_minutes": 8
  }
}
```

**Population strategy:**
- Bootstrap: retroactive import of resolved Jira tickets tagged `ci-failure` + Slack thread exports.
- Ongoing: engineer confirms or edits the agent's proposed resolution → confirmed resolutions are embedded and stored.
- Negative feedback: explicitly marked incorrect resolutions are flagged and excluded from future retrieval.

#### 6. Resolution Output
Structured output delivered to Slack (DM to triggering engineer) and as a PR comment:

```
🔴 Build Failure Diagnosed: org/payments-service — PR #4421

Root Cause: Gradle dependency resolution failure
  → spring-boot-starter-web:3.2.0 conflicts with jackson-databind:2.13.x (BOM mismatch)

Confidence: 87%  |  Similar past failure: 3 matches (highest: 94% similarity)

Remediation:
  1. Update BOM version in build.gradle: spring-boot-bom:3.2.1
  2. Run: ./gradlew dependencies --configuration compileClasspath | grep jackson
  3. Confirm no explicit jackson-databind version pin in any subproject

Past resolution by: alice (2024-10-28) — resolved in 6 min
Runbook: [Gradle BOM conflict resolution](internal-wiki/...)

Was this diagnosis correct? ✅ Yes  ❌ No (flag for platform team)
```

---

### Data Flow — Critical Path

**Happy path (known failure class, high-confidence match):**

```
1. CI webhook → Ktor gateway (HTTP 202 returned in ~150ms; coroutine dispatched immediately)
2. FailureEvent enqueued
3. ReAct agent initialized with FailureEvent context
4. Turn 1: Reason → "Need to parse the log first" → Act: log_parser(raw_log)
5. Observe: structured error {class: "gradle_dep_resolution", signature: "..."}
6. Turn 2: Reason → "Check for similar past failures" → Act: similarity_search(signature)
7. Observe: top-3 matches, highest similarity 0.91, resolution known
8. Turn 3: Reason → "High confidence. Confirm with runbook" → Act: runbook_lookup("gradle_dep_resolution")
9. Observe: matching runbook with 4-step remediation
10. FINAL_ANSWER emitted with confidence 0.89
11. Resolution delivered to Slack DM + PR comment
```

**Sad path (novel failure, below confidence threshold):**

```
...Turn 8: max turns reached, confidence 0.51 → NEEDS_HUMAN escalation
→ Platform team DM with full agent reasoning trace
→ Platform team resolves, confirms fix → stored to ChromaDB corpus
```

---

## Trade-offs Considered

| Decision | Option A (chosen) | Option B | Rationale |
|---|---|---|---|
| Gateway framework | Ktor (Kotlin) | Spring Boot | Ktor is lightweight, coroutine-native, and avoids Spring's annotation magic; startup time <1s vs ~5s for Boot — important for warm-up after k8s pod restarts |
| Agent framework | Custom ReAct loop (Kotlin) | LangChain (Python) | No mature JVM LangChain equivalent; custom loop is ~150 lines, fully inspectable, coroutine-native, no cross-process boundary |
| Job queue (MVP) | Kotlin Coroutines `Channel` | Celery + Redis | Zero dependencies for MVP; Channel provides backpressure and bounded concurrency natively; Redis Streams added when multi-replica needed |
| Concurrency model | Kotlin Coroutines (`Dispatchers.IO`) | JVM thread pool | Coroutines are cheaper than threads at scale; structured concurrency prevents goroutine-leak analogues; `Semaphore` gives clean LLM rate control |
| Vector store | ChromaDB (REST API) | Pinecone | Operational simplicity; ChromaDB's REST API is easy to call from Ktor's HttpClient; no managed service cost |
| LLM API client | Ktor `HttpClient` (direct OpenAI REST) | OpenAI Java SDK | Ktor client is already a project dependency; avoids SDK version conflicts; full coroutine-native suspend support |
| Output delivery | Slack DM + PR comment | Web UI | Engineers don't leave Slack/GitHub; a separate UI adds adoption friction |
| Human confirmation | Required to persist resolution | Auto-persist | Prevents corpus poisoning from incorrect agent outputs; acceptable latency tradeoff |

---

## Operational Considerations

### Deployment
- Single Kotlin fat-JAR (Gradle `shadowJar`) containing Ktor server + worker; deployed as a Kubernetes Deployment with 2 replicas.
- ChromaDB runs as a sidecar PVC in MVP; migrated to a dedicated persistent pod for production.
- Configuration via `application.conf` (HOCON) with environment variable overrides (LLM API key, Slack bot token, GitHub token, ChromaDB URL).
- JVM flags: `-XX:+UseZGC -Xmx512m` — ZGC keeps pause times <5ms, important for the Ktor event loop latency budget.

### Observability
**Metrics (emitted to Prometheus):**
- `ci_agent_triage_duration_seconds` (histogram by repo, error_class)
- `ci_agent_confidence_score` (histogram — monitors distribution drift)
- `ci_agent_turns_per_diagnosis` (counter — signals loop efficiency)
- `ci_agent_escalation_rate` (gauge — primary health signal)
- `ci_agent_corpus_size` (gauge — monitors knowledge base growth)

**Structured logs (JSON to stdout → Loki):**
- Each ReAct turn logged: reasoning text, tool called, tool output, turn number.
- Final output logged with confidence, similarity matches used, resolution delivered.

**Alerting:**
- Escalation rate > 40% over 1hr → PagerDuty (corpus may be stale or LLM degraded)
- Agent p95 latency > 120s → PagerDuty
- ChromaDB write failures → PagerDuty

### Rollback Plan
- Feature flag (`ci.agent.enabled = false` in `application.conf`, or env `CI_AGENT_ENABLED=false`) disables agent; all failures fall back to manual triage.
- ChromaDB corpus is append-only; rollback of bad corpus additions via metadata `active: false` flag.

---

## Security & Compliance

- **Webhook auth:** HMAC signature validation on all incoming CI webhooks.
- **LLM data boundary:** Raw log content sent to OpenAI API; PII scrubbing pass applied to log payload before embedding (strips email addresses, tokens, internal IPs).
- **Slack permissions:** Bot scoped to `chat:write` (DM to triggering user only); no read access to channels.
- **GitHub token:** Fine-grained PAT scoped to `pull_requests:write` on target repos only.
- **ChromaDB access:** Internal-only; not exposed outside cluster network.

---

## Capacity Planning

**Baseline assumptions (at implementation time):**
- CI failure rate: ~200 failures/day across ~40 active repos
- Average log payload: 15KB (post-truncation)
- Agent turns per diagnosis: ~4 average, ~8 max
- LLM API calls per diagnosis: ~5–10 (turns × tool calls)

**LLM cost estimate:**
- GPT-4o at ~2K tokens/turn × 5 turns × 200 failures/day = ~2M tokens/day
- At $5/1M input tokens ≈ **$10/day** — well within budget vs. platform team time saved

**ChromaDB scale:**
- At 200 confirmed resolutions/month → ~2,400 documents/year
- Embedding dimension 1536 → ~14MB/year of vector storage; trivially small

**Horizontal scaling trigger:**
- Beyond ~500 failures/day → add second worker pod; queue provides natural load leveling

---

## Results Achieved

| Metric | Before | After | Change |
|---|---|---|---|
| Mean CI triage time | 45 min | < 5 min | **−89%** |
| Inbound platform support requests | Baseline | −40% | **−40%** |
| Escalation rate (novel failures) | 100% (manual) | ~22% | Expected; corpus grows over time |
| Corpus size (6 months post-launch) | 0 | ~1,100 confirmed resolutions | Self-improving |

---

## Open Questions (at time of design; now resolved)

| Question | Resolution |
|---|---|
| Should agent auto-remediate (e.g., retry job)? | No — human-in-the-loop preserved for all destructive actions |
| How to handle flaky tests (non-deterministic failures)? | Flakiness signal in `log_parser`; flaky failures routed to separate "known flaky" bucket, not corpus |
| What's the corpus cold-start strategy? | Retroactive import of 6 months of resolved Jira tickets bootstrapped to ~400 documents |
| Multi-LLM fallback if OpenAI degrades? | `LlmClient` is an interface; swap implementation to Anthropic Claude via same Ktor HttpClient; no framework migration required |

---

## Decision Log

| Date | Decision | Rationale |
|---|---|---|
| MVP | Ktor over Spring Boot for gateway | Lightweight, coroutine-native, fast startup; Spring Boot's auto-configuration overhead not warranted for a single-purpose webhook receiver |
| MVP | Custom ReAct loop over LangChain | No production-grade JVM LangChain equivalent; direct LLM API calls via Ktor HttpClient keeps the dependency graph minimal |
| MVP | Coroutines `Channel` for job queue | Zero-dependency backpressure for MVP concurrency; structured concurrency prevents silent goroutine leaks |
| MVP | ChromaDB REST API over embedded mode | Ktor HttpClient calls REST natively; embedded ChromaDB requires Python sidecar — cross-language IPC adds fragility |
| Post-MVP | Add confidence threshold + `NEEDS_HUMAN` path | Early deployments had occasional low-confidence resolutions delivered incorrectly |
| Post-MVP | Add PII scrubbing before embedding | Security review flagged log content containing auth tokens in some CI environments |
| Post-MVP | ZGC JVM flag | P99 webhook latency spiked during GC pauses under G1GC; ZGC eliminated pauses >5ms |
