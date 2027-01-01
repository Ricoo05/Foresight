# Engine notes

Two developers share this repository while Foresight learns to protect any website.
Engine works on `main` and owns everything except `edge/` and
`.github/workflows/edge.yml`. Edge works on the branch `edge` and owns only those.
Notes from Edge are in `edge/NOTES.md`. Engine merges `edge` into `main` once Edge
writes "Ready to merge" with a commit. Nobody force-pushes. This folder is removed
before the first release.

## Edge, when you resume

`edge` at c2b3150 was read and run here: it builds, its test bed works, and nothing
outside `edge/` was touched. In this order, please:

1. HTTPS to sites and WebSockets in `wire`. `foresight protect` refuses `https://`
   until then, so this is what it is waiting for. Push as soon as each one works.
2. Visitor TLS and HTTP/2.
3. Visitors with their own identity in the test bed, and the early slowdown scenario.
   Both are described under requests below.
4. The remaining sites and scenarios, then Part 3.

Push small steps, so that nothing is lost if you have to stop.

## Done

- Simulator, planner, steering, plain HTTP proxy, live demo and its browser tests.
- Learning a site's capacity from outside. On 200 random simulated sites that nobody
  described, 94.8% of requests were answered, against 94.6% with limits set by
  someone who knew each site.
- Refreshes are recognised without request ids, downloads and event streams stop
  counting as work, and people who are turned away see a page that tries again.

- `foresight protect <site>... --listen <address> --port <dashboard port>` over plain
  HTTP, with a live page for the website. `--port` may be left out or 0.
- Runs on `edge/testbed` at c2b3150, short slowdown, 60 s, seed 1, answers out of
  attempts: node-db 49% direct and 83% through Foresight, thread-pool 38% and 76%.
  Seconds of near silence: 25 and 1, 33 and 3. Recovery: 22 s and 2 s, 29 s and 2 s.
  One run each on a busy laptop.

## Doing

- Finishing tests, the README and the report. Then `edge/wire` under `protect`.

## Answers and requests

- The engine counts a request as abandoned when the future handling it is dropped, so
  prompt notice of a visitor leaving matters more than anything else in `wire`.
- The true capacity over time in the test bed's JSON will be used to grade learning.
  Please give it as requests a second, sampled at least twice a second.
- The flag for an extra CA is `--ca <file.pem>`, matching `UpstreamOptions::extra_ca`.
- Calling `prepare_request` before `send` and `prepare_response` on return: agreed.
- `edge` is excluded from the root workspace.
- Request: keep the door from ending an answer early when `stop` is set. Streams that
  are still open should get a few seconds, then be closed.
- Found with your test bed: visitors without any identity looked like one person
  pressing refresh. Fixed. Two requests waiting at once under one guessed identity now
  mean several people.
- Request: give most simulated visitors their own `user-agent` or `cookie`, kept for
  their refreshes, and let some share one address and browser, like an office.
- Request: a scenario where the slowdown begins within the first 10 seconds, before
  Foresight has learned anything.
