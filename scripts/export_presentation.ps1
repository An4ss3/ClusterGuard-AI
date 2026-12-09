# Export the PPTX with Microsoft PowerPoint: PDF + one PNG per slide (for visual inspection).
param([string]$Pptx = "presentation\Presentation_ClusterGuard_AI.pptx")
$full = (Resolve-Path $Pptx).Path
$pdf = [IO.Path]::ChangeExtension($full, ".pdf")
$png = Join-Path (Split-Path $full) "build\slides"
New-Item -ItemType Directory -Force $png | Out-Null
Get-ChildItem $png -Filter *.png | Remove-Item
$app = New-Object -ComObject PowerPoint.Application
try {
    $d = $app.Presentations.Open($full, $true, $false, $false)   # read-only, no window
    $d.SaveAs($pdf, 32)                                          # ppSaveAsPDF
    for ($i = 1; $i -le $d.Slides.Count; $i++) { $d.Slides.Item($i).Export((Join-Path $png ("slide{0:D2}.png" -f $i)), "PNG", 1920, 1080) }
    "slides=$($d.Slides.Count) pdf=$([math]::Round((Get-Item $pdf).Length/1MB,2)) MB"
    $d.Close()
} finally { $app.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($app) }
