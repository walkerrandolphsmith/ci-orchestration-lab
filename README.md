# ci-orchestration-lab

A lab that decouples CI orchestration from execution: a webhook receiver decides which commits on main to test together, and a scheduler runs those groups as GitHub Actions pipelines in parallel, with a fallback to a smaller passing group when a larger one fails.
