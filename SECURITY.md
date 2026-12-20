# Reporting a security issue

Use **Security → Report a vulnerability** on GitHub if enabled. If unavailable, open a general issue requesting a private contact channel without including details of the vulnerability. Wait for a private channel before sharing sensitive information.

Include the affected commit, component, potential impact and a minimal reproduction using fictional records. Remove tokens, connection strings, personal information and private hostnames. Never attach a real database export, an environment file or a full Airflow log.

## Before publishing changes

- Review staged files and Git history for credentials, including deleted configuration and notebook outputs. Revoke or rotate exposed credentials immediately.
- Keep database URLs, cloud tokens and Airflow runtime files outside version control. Commit only templates with empty credential fields.
- Use a disposable local database for development. Keep cloud storage private.
- Treat generated dashboards as data exports. Inspect the embedded JSON before sharing even if the current screen is filtered.
