# PR-owned image pins

The PR maker pushes its branch, requests `build.Build` for that head, waits for
the result, and commits the marked manifest pins in its own branch. The builder
only reads GitHub and pushes images to zot. It never commits pins.

`Image.Reference(registry)` takes the node-reachable registry from the PR maker's
configuration. This differs from the builder's internal push address,
`zot.registry.svc:5000`. `PinFiles(files, registry, images)` returns changed
repository-relative files under `kubernetes/`. It updates only digest references
whose `# p7-image: <name>` marker and package match a returned image. It accepts
`image:` and named settings such as `emulator-image:`. Missing image markers,
wrong packages and tag-only references fail rather than silently skipping pins.
Unmarked images, including infrastructure images on ghcr, are unchanged.

## Dockerfile base images

Pin each `FROM` as `image:tag@sha256:<digest>`. The tag records the upstream
version and the digest selects the exact bytes. Use the top-level image index
digest from `docker buildx imagetools inspect image:tag`, not a digest listed
under `Manifests`. This lets the builder select the manifest for its platform.
When refreshing a base, verify that the index includes `linux/amd64`, which
the publishing workflows build. `scripts/check-image-versions`, run in CI,
fails when a `FROM` has no digest, when the two Dockerfiles name different
`golang` references, or when a tag differs from the `go.mod` that owns it.
These pins are build inputs and are not rewritten by `PinFiles`.

## Workflow action pins

Each `uses:` in `.github/workflows` names a full commit followed by a
`# vX.Y.Z` comment for the release it came from. To move to another release,
resolve its commit with `gh api repos/<owner>/<action>/commits/<tag> --jq .sha`
and replace both the commit and the comment in every workflow that uses the
action.

## Current cluster endpoint

The configured pull address is `10.10.20.21:30500`. This is oku-wk-01's node IP,
not a VIP. On 2026-11-20, zot's Service was NodePort 30500 with
`externalTrafficPolicy: Cluster`, so the NodePort routes through any live worker
to zot, currently on oku-wk-03. Worker addresses .21 through .24 have registry
TLS configured. There is no zot LoadBalancer VIP. The ingress VIP
`10.10.20.100` is assigned to Traefik and is not a registry endpoint.

The chosen reference therefore depends on oku-wk-01 being reachable, even if zot
itself is healthy elsewhere. Choosing another worker in configuration removes
that particular dependency only after the PR maker re-pins references. A stable
registry VIP or hostname needs platform routing, a matching server certificate
and node RegistryTLSConfig before it can replace this endpoint. No Talos or
registry routing change is part of this SDK change.

Existing important images continue to be built on ghcr through GitHub Actions.
There is no ghcr-to-zot mirror and no fallback registry rewrite.

## Deploy on push

A pin pull request needs a PR maker, and a merge made any other way (an
implement flow, an operator, a version bump) has none. `build.DeployOnPush`
closes that gap for the repository's deploy branch:

1. The builder's push subscriber (`PushHandler`, `--deploy-on-push`) starts the
   workflow `deploy/<repository>/<commit>` on the `pin` queue for a push that
   touches an input path, in place of the plain main build. A redelivered push
   joins it.
2. `ClassifyPush` compares the head's tree with the branch as it was before
   the push (`before` of the delivery, so a push of several commits is judged as
   a whole; the commit's only parent when `before` is empty, zeros or unknown).
   `IsPinRewrite` is true when the files and modes are the same and only the
   reference of marked `# p7-image:` lines under `kubernetes/` changed. Such a
   push is built (it finds the `inputs-` tags and only adds `main-<commit>-<name>`)
   and then ends, so a pin pull request's own merge never starts another one.
3. Otherwise the main build of the commit runs (`TriggerMain`), then `PlanPin`
   asks whether the pins would change. It ends with `pins-current` when they
   would not and `disabled` when pin-only auto-merge is not enabled for the
   repository. When the branch has moved past the commit while it was building,
   the deploy follows it: it builds and plans the branch's head instead (up to
   three times, then `superseded`). A push that touched no input starts no
   deploy of its own, so nothing else would pin what the first build made, and a
   newer push that does deploy runs the same steps on the same head and finds the
   same branch and pull request (every step is repeatable).
4. `EnsurePinBranch`, `PinBranch` and `OpenPinPull` make the branch
   `chat/pin-<commit12>`, commit only the `PinFiles` rewrite on it and open the
   pull request, closing earlier (lower numbered) unmerged pin pull requests. A
   deploy whose commit is no longer the branch's head opens nothing and ends
   `superseded`. The `chat/` prefix
   is what `MergePinPull` already requires of a PR maker's branch.
5. `AutoMergePull` merges it under its existing rules: opt-in repository and CI
   workflow, the whole live diff equal to `PinOnly`, the exact-head CI run
   succeeded, then a squash merge of the expected head. A pull request that
   fails a rule stays open for normal review (`open`).
6. `CommentPinPull` records the clock on the pull request: commit time, build
   finished, pull request opened, merged, each as the time since the workflow
   started. The rollout after the merge is Flux's and is read from the cluster.

The workflow and its activities run in `p7 pinner`, a worker on the `pin`
queue that holds the tenant's pull request credentials as PDP placeholders
(`--github-placeholder`, and `--github-merge-placeholder` for a tenant whose
pull request binding refuses merging, since PDP admits a merge only through a
binding of its own). The builder keeps reading only. `--registry` is the
node-reachable address that manifests pin, `--ci-workflow` the workflow whose
`pull_request` run must pass.

Limits: the deploy branch must be the repository's default branch (the merge
rule refuses another base). A push that does not touch an input path starts
nothing, as before. Pin branches are not deleted (a scoped PDP binding cannot
delete refs), so a repository should delete head branches on merge.
