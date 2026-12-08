# Upload source CSVs using the stage layout in structure.png.

$ErrorActionPreference = 'Stop'

# Local folder -> stage prefix
$folders = [ordered]@{
    'location'         = 'location'
    'restaurant'       = 'restaurant'
    'customer'         = 'customer'
    'customer-address' = 'customer_address'
    'menu'             = 'menu'
    'delivery-agent'   = 'delivery_agent'
    'delivery'         = 'delivery'
    'order'            = 'orders'
    'order-item'       = 'order_item'
}

# Check the CLI and input folders before uploading.
Get-Command snow -ErrorAction Stop | Out-Null

foreach ($batch in @('initial', 'delta')) {
    foreach ($folder in $folders.GetEnumerator()) {
        $localFolder = Join-Path $PSScriptRoot "data/$batch/$($folder.Key)"
        $files = @(Get-ChildItem -LiteralPath $localFolder -Filter '*.csv' -File)

        if ($files.Count -eq 0) {
            throw "No CSV files found in $localFolder"
        }
    }
}

# Upload initial and delta files. Login audit and variant files stay local.
foreach ($batch in @('initial', 'delta')) {
    foreach ($folder in $folders.GetEnumerator()) {
        $source = Join-Path $PSScriptRoot "data/$batch/$($folder.Key)"
        $target = "@SWIGGY_DB.STAGE_SCH.CSV_STG/$batch/$($folder.Value)/"

        Write-Host "Uploading $batch/$($folder.Value)"
        snow stage copy $source $target --connection swiggy

        if ($LASTEXITCODE -ne 0) {
            throw "Upload failed for $batch/$($folder.Value). Check the error above."
        }
    }
}

Write-Host 'Uploads finished. Run sql/01_check_uploaded_files.sql in your SQL editor.'
