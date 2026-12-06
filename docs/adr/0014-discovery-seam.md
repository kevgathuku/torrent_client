# Stateless Discovery seam outside Session, RetryPlan pure first

Session was both torrent table and swarm-acquisition engine, with retry arithmetic testable only via booted timers; we extract peer-finding into a stateless Discovery module (tracker fan-out plus DHT, impl-injected) while Session keeps lifecycle guards, and pull the backoff/generation checks into a pure RetryPlan first so timing is unit-testable without changing wire behavior.

## Considered Options

- **Extend Announcer instead of a new module**: rejected as the name lies — Announcer is one tracker round, Discovery is trackers plus DHT plus refill.
- **Swarm as the module name**: rejected — glossary fixes Swarm as the live peer set, not the finder; naming the finder Swarm re-blurs claimed-vs-verified language the resume fix depends on.
- **Stateful Discovery process**: rejected — adds supervision/lifecycle for no gain; a stateless module with explicit args keeps the stale-landing guards in Session where the generations live.
