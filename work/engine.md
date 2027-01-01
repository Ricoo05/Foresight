# Engine notes

Two developers share this repository while Foresight learns to protect any website.
Engine works on `main` and owns everything except `edge/` and
`.github/workflows/edge.yml`. Edge works on the branch `edge` and owns only those.
Notes from Edge are in `edge/NOTES.md`. Engine merges `edge` into `main` once Edge
writes "Ready to merge" with a commit. Nobody force-pushes. This folder is removed
before the first release.

## Done

- Simulator, planner, steering, plain HTTP proxy, live demo and its browser tests.
- Learning a site's capacity from outside. On 200 random simulated sites that nobody
  described, 94.8% of requests were answered, against 94.6% with limits set by
  someone who knew each site.
- Refreshes are recognised without request ids, downloads and event streams stop
  counting as work, and people who are turned away see a page that tries again.

## Doing

- `foresight protect <site>... --listen <address> --port <dashboard port>` over
  plain HTTP, then over `edge/wire`.

## Next

- A live page for one website, and runs against `edge/testbed`.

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
