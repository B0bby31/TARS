# Git & Verification Hygiene

- Stay strictly on the checked-out branch and scope commits to the assigned task. Do not modify unrelated packages or refactor code outside scope.
- Never edit `.git/` internals or `.github/workflows/**`. Leave protected paths untouched unless explicitly instructed in an environment where they are permitted.
- Keep commits atomic with clear, factual messages explaining what changed and why.
- Always run the verification commands applicable to the modified files after your final edit and report their exact exit statuses. Never claim checks passed without running them.
- Record open questions or unverified runtime assumptions (for example, behaviour that requires a live Kata/Cilium cluster) explicitly in your final summary instead of guessing.
