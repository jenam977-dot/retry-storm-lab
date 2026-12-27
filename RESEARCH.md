# Research — why retry storms, why a simulator

## The failure

A retry storm is a positive feedback loop: a dependency slows down, callers
time out, retries add load, the dependency slows further, more timeouts,
more retries. The original trigger can last seconds; the outage sustains
itself because the system now spends its capacity on retry attempts, many
for callers who already gave up. This is the classic **metastable failure**:
fixing the trigger does not end the outage.

Key mechanisms found in the literature and postmortems:

1. **Amplification multiplies across layers.** Retries at every hop turn one
   user action into dozens of backend attempts: 3 attempts at each of 4
   layers = 81 calls to the service behind them. AWS's builders' library
   rule: retry at a single point in the stack. Google's SRE book makes the
   same point for cascading failures.
2. **Backoff without jitter synchronizes.** Clients that fail together and
   back off on the same schedule retry together, in waves. AWS's
   Architecture Blog simulation found unjittered backoff the clear loser;
   full jitter (`sleep = random(0, min(cap, base * 2^attempt))`) spreads
   the wave. The AWS SDKs use full jitter.
3. **Backoff/jitter do not bound total load.** They change when retries
   arrive, not how many. In a controlled comparison (140 rps offered,
   ~200 rps capacity, 3 retries), backoff with and without jitter both
   failed to recover; a circuit breaker recovered in 1–3s, a bounded server
   queue almost immediately, and a 10% retry budget stopped growth but
   recovered slowly. Only bounding mechanisms end a storm.
4. **Retry budgets cap the blast radius.** Google's client-side policy:
   max 3 attempts per request AND retries below 10% of requests, turning a
   potential ~3x load growth into ~1.1x. AWS SDK standard mode uses a
   token-bucket retry quota (500 tokens, 14 per transient retry).
5. **Timeouts create wasted work.** When a client times out, the server
   usually keeps working. The retry queues behind the abandoned attempt.
   Parent timeout shorter than child worst-case duration guarantees this.
6. **Non-idempotent retries are correctness bugs**, not just load: a retry
   after a timeout can repeat a committed write. Idempotency keys or no
   retry.

## The gap

- Runtime libraries (tenacity, Polly, resilience4j, SDK retry modes)
  execute a policy; none tell you what the *composition* of policies across
  your whole chain does during a fault.
- Blog simulations use the author's numbers, not yours.
- Load tests can find this, but expensively, late, and one configuration at
  a time — comparing five fixes means five load tests.

Retry Storm Lab fills it: a deterministic discrete-event simulator of the
full chain (Poisson arrivals, FIFO dependency queue sized by Little's law,
abandoned work keeps running, token-bucket budgets, breaker state machines,
deadlines), analytic amplification math, static findings, automatic
what-if simulation of the standard fixes, and a traffic sweep to find the
collapse point. Offline, zero-dependency, CI-gateable by seed.

## Sources consulted (27 Dec 2026)

- https://cleartechy.com/article/cascading-retry-storms-adaptive-concurrency-limits
  — metastable failure anatomy, 81x amplification trap, retry token buckets.
- https://loadfocus.com/blog/retry-storm/ — controlled comparison of 7
  retry policies in one outage; backoff/jitter alone did not recover,
  breaker and bounded queue did.
- https://discuss.ai.google.dev/t/api-retry-storms-causes-risks-and-how-to-prevent-them/217007
  — storm mechanics, multi-layer amplification, synchronized retries.
- https://builder.aws.com/content/3NBjkneiEt3JRTVmJ6k9pgeotJa — AWS
  guidance: explicit timeouts, retry at one layer, full jitter, SDK retry
  quota token bucket.
- https://blog.riteshrana.engineer/posts/retries-with-exponential-backoff-and-jitter/
  — one-layer rule, jitter variants, budget + deadline, idempotency.
- https://ukpratik.github.io/seniorengineerpath/learn/backoff-jitter-retry-budgets
  — Google 10% budget math (3x -> 1.1x), AWS quota numbers.
- https://www.behindscale.com/articles/aws-timeouts-retries-backoff-jitter
  — Brooker/Amazon: timeouts first, token bucket since 2016, idempotency
  tokens.
- https://fallowlone.com/en/learn/networking/12-putting-it-together/07-resilience-and-cascades
  — cascade anatomy, twelve-layer retry problem, defense table.

Distinct from the previous 17 tools (gateway/API health, PR radar/guard,
env doctor, flaky hunter, docker slim, API contract, repo x-ray, dependency
time machine, prompt regression, log detective, AI code review gate, MCP
guardian, migration gate, cron chaos, LLM race): none simulate runtime
resilience policy composition or metastable failure.
