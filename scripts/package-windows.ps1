$ErrorActionPreference = 'Stop'

$projectDirectory = Split-Path -Parent $PSScriptRoot
$pom = [xml](Get-Content -Raw (Join-Path $projectDirectory 'pom.xml'))
$version = $pom.project.version
$target = Join-Path $projectDirectory 'target'
$jar = Join-Path $target "FileIndexer-$version.jar"

if (-not (Test-Path -LiteralPath $jar -PathType Leaf)) {
    throw "Run mvn package first. Missing $jar"
}

$jpackage = if ($env:JAVA_HOME) {
    Join-Path $env:JAVA_HOME 'bin/jpackage.exe'
} else {
    (Get-Command jpackage.exe).Source
}

$packageDirectory = Join-Path $target "windows-$([Guid]::NewGuid().ToString('N'))"
$inputDirectory = Join-Path $packageDirectory 'input'
New-Item -ItemType Directory -Path $inputDirectory | Out-Null
Copy-Item -LiteralPath $jar -Destination $inputDirectory

& $jpackage --type app-image --name FileIndexer --app-version $version `
    --input $inputDirectory --main-jar (Split-Path -Leaf $jar) `
    --dest $packageDirectory --win-console --add-modules java.base,jdk.charsets
if ($LASTEXITCODE -ne 0) {
    throw "jpackage failed with exit code $LASTEXITCODE"
}

$appDirectory = Join-Path $packageDirectory 'FileIndexer'
$jdkRelease = Join-Path (Split-Path -Parent (Split-Path -Parent $jpackage)) 'release'
$architecture = (Get-Content -LiteralPath $jdkRelease | Select-String '^OS_ARCH=').Line
$platform = switch ($architecture) {
    'OS_ARCH="x86_64"' { 'x64' }
    'OS_ARCH="aarch64"' { 'arm64' }
    default { throw "Unsupported JDK architecture: $architecture" }
}
$archiveName = "FileIndexer-$version-windows-$platform.zip"
$pendingArchive = Join-Path $packageDirectory $archiveName
$archive = Join-Path $target $archiveName
Add-Type -AssemblyName System.IO.Compression.FileSystem
[System.IO.Compression.ZipFile]::CreateFromDirectory(
    $appDirectory, $pendingArchive, [System.IO.Compression.CompressionLevel]::Optimal, $true
)
Move-Item -LiteralPath $pendingArchive -Destination $archive -Force
Write-Output $archive
