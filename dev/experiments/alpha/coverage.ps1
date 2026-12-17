# Run in a new PowerShell 7 process on Windows. Do not reuse a profile directory.
param(
    [Parameter(Mandatory)][string]$Out,
    [Parameter(Mandatory)][string]$LlvmBin,
    [string]$Dev = "$PSScriptRoot/../..",
    [string]$VoicePackage
)
$ErrorActionPreference = 'Stop'
$env:RUSTUP_TOOLCHAIN = 'stable'
$Dev = (Resolve-Path -LiteralPath $Dev).Path
$LlvmBin = (Resolve-Path -LiteralPath $LlvmBin).Path
$Out = [IO.Path]::GetFullPath($Out, (Get-Location).Path)
if (Test-Path -LiteralPath $Out) { throw "Use a new directory for Out" }
if ($VoicePackage) { $env:PCS_VOICE_PACKAGE = (Resolve-Path -LiteralPath $VoicePackage).Path }
if ($Out.StartsWith((Split-Path -Parent $Dev) + '\', [StringComparison]::OrdinalIgnoreCase)) {
    throw "Store artifacts outside the source checkout"
}
Set-Location -LiteralPath $Dev
$version = rustc -Vv
if ($version[0] -notmatch '^rustc 1\.96\.0 ') { throw $version[0] }
$llvm = ($version | Where-Object { $_ -like 'LLVM version:*' }) -replace 'LLVM version: ', ''
if (!$llvm -or !((& "$LlvmBin/llvm-cov.exe" --version) -match [regex]::Escape($llvm))) {
    throw "Use llvm-tools-preview matching $llvm"
}
New-Item -ItemType Directory -Path "$Out/raw" | Out-Null
$env:CARGO_NET_OFFLINE = 'true'
$env:CARGO_TARGET_DIR = "$Out/target"
$env:RUSTC_WORKSPACE_WRAPPER = "$Out/capture.exe"
$env:CARGO_PROFILE_TEST_DEBUG = 1
$env:CARGO_PROFILE_DEV_DEBUG = 1
$env:CARGO_INCREMENTAL = 0
$env:LLVM_PROFILE_FILE = "$Out/raw/%p-%m.profraw"
rustc --edition=2021 "$PSScriptRoot/capture.rs" -o $env:RUSTC_WORKSPACE_WRAPPER
if ($LASTEXITCODE) { throw 'coverage wrapper compilation failed' }
cargo test --offline --locked --workspace --all-targets --message-format=json-render-diagnostics 1> "$Out/cargo.ndjson" 2> "$Out/build.log"
if ($LASTEXITCODE) { throw 'workspace tests failed' }
$tests = @(Get-Content -LiteralPath "$Out/cargo.ndjson" -Encoding utf8 |
    Where-Object { $_.StartsWith('{"reason"') } | ForEach-Object { $_ | ConvertFrom-Json } |
    Where-Object { $_.executable -and $_.profile.test })
$libs = @($tests | Where-Object { $_.target.kind -contains 'lib' })
$app = @($libs | Where-Object { $_.target.name -eq 'pcs_app' })
if ($libs.Count -ne 8 -or $app.Count -ne 1) { throw 'incomplete instrumented workspace' }
$tests.executable | Set-Content -LiteralPath "$Out/bins.txt" -Encoding utf8
$objects = foreach ($test in $tests) { '-object'; $test.executable }
$bin = $app[0].executable
function Invoke-PcsInstrumentedCase([string]$Case) {
    & $bin $Case --ignored *> "$Out/$Case.log"
    if ($LASTEXITCODE -or (Get-Content "$Out/$Case.log" -Raw) -notmatch 'test result: ok. 1 passed;') {
        throw "missing or failing instrumented case $Case"
    }
}
function Export-PcsProfile([string]$Folder) {
    $profile = "$Folder/cov.profdata"
    & "$LlvmBin/llvm-profdata.exe" merge -sparse -o $profile "$Out/raw"
    if ($LASTEXITCODE) { throw 'profile merge failed' }
    & "$LlvmBin/llvm-cov.exe" export -format=lcov @objects "-instr-profile=$profile" '-ignore-filename-regex=(\.cargo|rustc[/\\]|experiments[/\\])' > "$Folder/coverage.lcov"
    if ($LASTEXITCODE) { throw 'profile export failed' }
}
# Keep the common cross-language case in both arms. Never compile a different test host.
Invoke-PcsInstrumentedCase real_extension_actions
Export-PcsProfile $Out
if ($VoicePackage) {
    New-Item -ItemType Directory -Path "$Out/expanded" | Out-Null
    Invoke-PcsInstrumentedCase real_composed_practice
    Invoke-PcsInstrumentedCase native_voice_replay
    $env:PCS_M0_TRACE = "$Out/expanded/m0.json"
    Invoke-PcsInstrumentedCase replay_matrix
    Export-PcsProfile "$Out/expanded"
}
