---
trigger: always_on
---

# Git commit and pull request guidelines

Follow these rules when drafting commit messages, creating commits,
or preparing pull requests in JasmineGraph.

Reference: [How to Write a Git Commit Message](https://cbea.ms/git-commit/)

## 1. Commit message rules

- Limit the subject to 50 characters, including spaces.
- Capitalize the first letter and keep all remaining letters lowercase.
- Start with an imperative verb. Avoid past and continuous tenses.
- Do not end the subject with a period.
- Omit prefixes such as `feat:`, `fix:`, `fix(backend):`, `chore:` and `docs:`.
- Avoid emojis and unnecessary special characters.
- Keep the subject specific, concise and meaningful.
- Separate the optional body from the subject with a blank line.
- Wrap body lines at 72 characters. Explain what changed and why.

Every subject must grammatically complete this sentence.

> If applied, this commit will [commit subject]

Preferred starting verbs include Add, Fix, Update, Remove, Implement,
Refactor, Improve, Optimize, Replace, Rename, Prevent, Handle, Validate,
Simplify, Document, Enable, Disable, Reduce and Revert.

### Valid commit messages

- Add temporal edge validation
- Fix master crash during query execution
- Update entity resolution logic
- Remove redundant database connections
- Optimize graph ingestion pipeline

### Invalid commit messages

- Fixed master crash
- Adding temporal edge validation
- Update Entity Resolution Logic
- Fix memory leak.
- feat: add temporal filtering
- Minor changes
- More bug fixes
- WIP

## 2. Commit scope

- Keep commits atomic and independently reviewable.
- Include only one logical change per commit.
- Separate unrelated features, bug fixes and refactoring.
- Avoid unnecessary formatting changes.
- Exclude generated files, temporary files, credentials, debugging
  statements and unrelated modifications.
- Do not modify or revert unrelated user changes.

## 3. Pull request guidelines

- Apply the commit subject rules to PR titles.
- Keep each PR focused on a single logical objective.
- Verify the target branch before opening a PR.
- Keep the description concise and technically accurate.
- Reference related issues where applicable.
- Include relevant testing evidence and performance results.
- Disclose known limitations and unresolved issues.
- Never claim that unexecuted tests have passed.

## 4. Pull request description template

Use the following structure and omit irrelevant sections.

### Summary

Briefly describe the purpose of the change.

### Motivation

Explain the existing problem and why the change is necessary.

### Changes

- List the significant changes.

### Implementation details

Explain relevant algorithms and architectural decisions.

### Testing

Describe the tests executed, environment and results.

### Performance impact

Report relevant latency, throughput, memory or storage changes.

### Limitations

Document known limitations and unresolved edge cases.

### Related issues

Use `Closes #<issue_number>` when the PR resolves the issue.

## 5. Mandatory verification

Before creating a commit or opening a PR, complete these checks.

- Review the staged changes and complete diff.
- Verify that every commit message follows the rules above.
- Check for unintended file modifications.
- Run `git diff --check` and `git diff --cached --check` for whitespace errors.
- Follow existing JasmineGraph coding standards.
- Follow repository-specific Docker build and testing requirements in
  [Agent behavioral constraints](02_agent_behavior.md).
- Run applicable unit tests, integration tests and linters.
- Perform memory leak checks where applicable.
- Resolve merge conflicts before opening the PR.
- Report any verification steps that could not be completed.

## 6. Authorization

- Do not commit, push or open a PR without user authorization.
- Do not force push or rewrite published history without explicit approval.
- Never approve or merge your own PR.
- Require human maintainer approval before merging.
