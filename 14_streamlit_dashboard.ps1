# Deploy the revenue dashboard to Snowflake.

$ErrorActionPreference = 'Stop'
$projectPath = Join-Path $PSScriptRoot 'dashboard'

snow streamlit deploy revenue_dashboard --replace --project $projectPath --connection swiggy
if ($LASTEXITCODE -ne 0) {
    throw 'Dashboard deployment failed. Check the error above.'
}

snow streamlit get-url SWIGGY_DB.CONSUMPTION_SCH.SWIGGY_REVENUE_DASHBOARD --connection swiggy
if ($LASTEXITCODE -ne 0) {
    throw 'Could not retrieve the dashboard URL.'
}
