# One-time setup so Airflow (in Docker) can read SQL Server with a SQL login.
# - Restarts SQL Server (needs admin) so SQL logins and the fixed port 1433 take effect.
# - Asks for a password, creates/updates the read-only login aw_reader on AdventureWorks2012,
#   and writes SQL_SERVER_AUTH_MODE / USERNAME / PASSWORD into .env.
# The password is never printed and never put on a command line.
param(
    # Named instance on this machine, e.g. localhost\SQLEXPRESS; pass -Instance for yours.
    [string]$Instance = "localhost\SQLEXPRESS",
    [string]$ServiceName = "",
    [string]$Database = "AdventureWorks2012",
    [string]$Login = "aw_reader"
)
$ErrorActionPreference = "Stop"
# A named instance runs as the service MSSQL$<instance name>.
if (-not $ServiceName) { $ServiceName = "MSSQL`$" + ($Instance -split "\\")[-1] }
$envFile = Join-Path $PSScriptRoot "..\..\.env"

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator)
$listening = [bool](Get-NetTCPConnection -LocalPort 1433 -State Listen -ErrorAction SilentlyContinue)
# Admin is only needed to restart SQL Server.
if (-not $listening -and -not $isAdmin) {
    Start-Process powershell -Verb RunAs -ArgumentList "-NoProfile -ExecutionPolicy Bypass -NoExit -File `"$PSCommandPath`""
    exit
}

# Already restarted with the fixed port? Then skip the restart.
if (-not $listening) {
    Write-Host "Restarting SQL Server ($ServiceName)..."
    Restart-Service -Name $ServiceName -Force
    Start-Sleep -Seconds 5
}

do {
    $first = Read-Host "Choose a password for SQL login '$Login'" -AsSecureString
    $second = Read-Host "Type it again" -AsSecureString
    $p1 = [Net.NetworkCredential]::new("", $first).Password
    $p2 = [Net.NetworkCredential]::new("", $second).Password
    # No quote characters: the value is stored single-quoted in .env.
    $ok = $p1.Length -ge 12 -and $p1 -ceq $p2 -and $p1 -notmatch "['`"]"
    if (-not $ok) { Write-Host "Passwords differ, are shorter than 12 characters, or contain a quote. Try again." }
} until ($ok)

$sql = @"
DECLARE @quoted nvarchar(300) = QUOTENAME(@pw, ''''), @name sysname = QUOTENAME(@login), @s nvarchar(max);
IF SUSER_ID(@login) IS NULL
    SET @s = N'CREATE LOGIN ' + @name + N' WITH PASSWORD = ' + @quoted + N', DEFAULT_DATABASE = ' + QUOTENAME(@db) + N', CHECK_POLICY = ON';
ELSE
    SET @s = N'ALTER LOGIN ' + @name + N' WITH PASSWORD = ' + @quoted + N'; ALTER LOGIN ' + @name + N' ENABLE;';
EXEC (@s);
SET @s = N'USE ' + QUOTENAME(@db) + N';
    IF USER_ID(' + QUOTENAME(@login, '''') + N') IS NULL CREATE USER ' + @name + N' FOR LOGIN ' + @name + N';
    ALTER ROLE db_datareader ADD MEMBER ' + @name + N';';
EXEC (@s);
"@
$conn = [Data.SqlClient.SqlConnection]::new("Server=$Instance;Database=master;Integrated Security=true")
$conn.Open()
$cmd = $conn.CreateCommand()
$cmd.CommandText = $sql
[void]$cmd.Parameters.AddWithValue("@pw", $p1)
[void]$cmd.Parameters.AddWithValue("@login", $Login)
[void]$cmd.Parameters.AddWithValue("@db", $Database)
[void]$cmd.ExecuteNonQuery()
$conn.Close()
Write-Host "Login $Login is ready (read-only on $Database)."

$builder = [Data.SqlClient.SqlConnectionStringBuilder]::new()
$builder["Data Source"] = "localhost,1433"
$builder["Initial Catalog"] = $Database
$builder["User ID"] = $Login
$builder["Password"] = $p1
$test = [Data.SqlClient.SqlConnection]::new($builder.ConnectionString)
$test.Open()
$count = $test.CreateCommand(); $count.CommandText = "SELECT COUNT(*) FROM Sales.SalesOrderHeader"
Write-Host ("SQL login test on port 1433: OK, {0} orders visible." -f $count.ExecuteScalar())
$test.Close()

$values = [ordered]@{ SQL_SERVER_AUTH_MODE = "sql"; SQL_SERVER_USERNAME = $Login; SQL_SERVER_PASSWORD = "'$p1'" }
$lines = @(if (Test-Path $envFile) { Get-Content $envFile })
foreach ($key in $values.Keys) {
    $line = "$key=$($values[$key])"
    $index = [Array]::FindIndex([string[]]$lines, [Predicate[string]]{ param($l) $l -match "^\s*$key\s*=" })
    if ($index -ge 0) { $lines[$index] = $line } else { $lines += $line }
}
[IO.File]::WriteAllLines([IO.Path]::GetFullPath($envFile), [string[]]$lines, [Text.UTF8Encoding]::new($false))
Write-Host ".env updated (SQL_SERVER_AUTH_MODE=sql, SQL_SERVER_USERNAME=$Login, password saved). Done - you can close this window."
