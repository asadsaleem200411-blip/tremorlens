# Contributing to TremorLens

Thanks for helping improve TremorLens. This guide describes a small, safe workflow for making and proposing changes.

TremorLens contains a React frontend, a FastAPI backend, PostgreSQL data access, and supporting ETL and analysis scripts. Read the relevant section of the project README before changing a part of the application.

## Start with a focused change

- Pick one bug, improvement, or documentation gap at a time.
- - Check the open pull requests and current main branch so the work does not duplicate an existing change.
  - - Keep a change small enough that another contributor can understand and review it quickly.
    - - For changes that could affect application behavior, describe what users will notice and how you checked it.
     
      - ## Use a branch and pull request
     
    - Create a branch from the latest main branch and use a name that describes the work, for example docs/setup-guide or fix/explorer-filter. Make the change on that branch, then open a pull request targeting main. A pull request lets the team review the diff and its checks before it becomes part of the project.
  - ## Write clear commit messages
- Use a short message that says what the commit changes. Examples:
- docs: clarify local setup steps
- - fix: handle empty event results
  - - feat: add explorer filter
   
    - Keep unrelated changes in separate commits so the history is easier to review.
   
  - ## Check the change before opening a pull request
- Read the diff and confirm it contains only the intended files. For documentation edits, read the rendered Markdown and follow any commands you added. For code edits, run the project’s relevant checks and describe the result in the pull request. If you could not run a check, say so clearly.
## Protect configuration and data

Do not add .env files, database passwords, API keys, private datasets, or generated local files to a commit. Keep local configuration on your computer, and use placeholders in documentation. Do not run destructive database commands against the shared project database.
