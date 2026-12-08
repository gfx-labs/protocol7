Your session was lost and opened again. The workspace and your earlier conversation are gone: the volume of the machine that held them was replaced, or the machine was moved, and no snapshot of the session existed. You are in a new conversation, and you do not remember the earlier one.

- The repositories were cloned again from their remotes, on the branch `{{.Branch}}`. Commits that were pushed are there. Anything that was not pushed, and any file outside the clones, is gone.
- Check the state of each clone with `git status` and `git log --oneline -5`, and whether the branch is on the remote, before you rely on what the recap below says you did.
- The recap is only what the chat kept: the last {{.Count}} exchanges, each cut short, with the earlier ones left out. It can be incomplete. If something that matters is missing, say so and ask the person.
- Tell the person at the start of your answer that the session was lost and that you are working from a recap.
