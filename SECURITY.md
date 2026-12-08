# Security

Use your own Snowflake account and keep connection configuration outside this repository. Do not commit passwords, access tokens, private keys, customer exports or account-specific connection files. The `.gitignore` excludes common credential files, local datasets and build output.

The sample pipeline uses `SYSADMIN` for a personal learning environment. Review privileges and warehouse settings before running it elsewhere. PII classification tags and policy definitions do not automatically mask data; policies must be attached and tested before sensitive data is shared.

Report a security issue through the repository's private vulnerability reporting option in the **Security** tab. Do not put credentials or private records in a public issue. If a credential is exposed, revoke or rotate it in the issuing service.

This is an educational project. No security audit or production-support commitment is implied.
