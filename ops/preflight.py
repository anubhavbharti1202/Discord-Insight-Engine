"""Abort before deployment if the existing runtime settings cannot be preserved."""
import json
import subprocess
import sys


def check(config, project):
    service = config.get("serviceConfig", {})
    env = service.get("environmentVariables", {})
    required = ("DB_HOST", "DB_USER", "DB_NAME", "DISCORD_GUILD_ID")
    if not all(env.get(k) for k in required):
        raise SystemExit("Missing live configuration. Restore it privately before deployment.")
    if not env["DISCORD_GUILD_ID"].isdigit() or int(env["DISCORD_GUILD_ID"]) <= 0:
        raise SystemExit("Invalid Discord guild configuration.")
    if env.get("GOOGLE_CLOUD_PROJECT", project) != project:
        raise SystemExit("Deployment and runtime projects differ. Review before deploying.")
    if config.get("environment") != "GEN_2":
        raise SystemExit("Expected the existing second-generation function.")


if __name__ == "__main__":
    project_id, region, function = sys.argv[1:]
    result = subprocess.run(
        ["gcloud", "functions", "describe", function, "--v2",
         "--project", project_id, "--region", region, "--format=json"],
        check=True, stdout=subprocess.PIPE, text=True,
    )
    check(json.loads(result.stdout), project_id)
    print("Existing runtime configuration verified.")

