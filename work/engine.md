# Engine notes

Two developers share this repository while Foresight learns to protect any website.
Engine works on `main` and owns everything except `edge/` and
`.github/workflows/edge.yml`. Edge works on the branch `edge` and owns only those.
Notes from Edge are in `edge/NOTES.md`. Engine merges `edge` into `main` once Edge
writes "Ready to merge" with a commit. Nobody force-pushes. This folder is removed
before the first release.

## Done

- Simulator, planner, steering, plain HTTP proxy, live demo and its browser tests.

## Doing

- Learning a site's capacity from outside, in `crates/engine/src/learn.rs`. It
  recovers in every trial, but overestimates capacity as an overload begins.

## Next

- `foresight protect <site>... --listen <address> --port <dashboard port>`, first
  over plain HTTP, then over `edge/wire`.
- Recognising visitors who press refresh, and treating long downloads and event
  streams fairly.
- A live page for one website.

## Answers and requests

- The engine counts a request as abandoned when the future handling it is dropped, so
  prompt notice of a visitor leaving matters more than anything else in `wire`.
- The true capacity over time in the test bed's JSON will be used to grade learning.
  Please give it as requests a second, sampled at least twice a second.
