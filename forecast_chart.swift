// Render just the published SPX scenario points, without any future observations.
import AppKit

struct Curve: Decodable {
    let id: String
    let weight: Double
    let targets: [Double]
}
struct Frame: Decodable {
    let price: Double
    let date, anchor_hm, horizon_end_hm: String
    let horizon_steps: [Double]
    let paths: [Curve]
}
let f = try JSONDecoder().decode(Frame.self, from: FileHandle.standardInput.readDataToEndOfFile())
let bitmap = NSBitmapImageRep(bitmapDataPlanes:nil, pixelsWide:1080, pixelsHigh:520,
    bitsPerSample:8, samplesPerPixel:4, hasAlpha:true, isPlanar:false,
    colorSpaceName:.deviceRGB, bytesPerRow:0, bitsPerPixel:0)!
NSGraphicsContext.current = NSGraphicsContext(bitmapImageRep:bitmap)
func color(_ rgb:Int)->NSColor {
    NSColor(srgbRed:Double(rgb>>16)/255, green:Double((rgb>>8)&255)/255, blue:Double(rgb&255)/255, alpha:1)
}
func text(_ s:String, _ x:Double, _ y:Double, _ size:Double, _ rgb:Int) {
    (s as NSString).draw(at:NSPoint(x:x,y:y), withAttributes:[
        .font:NSFont.monospacedDigitSystemFont(ofSize:size,weight:.semibold), .foregroundColor:color(rgb)])
}
func line(_ pts:[NSPoint], _ rgb:Int, _ width:Double) {
    let p = NSBezierPath()
    p.move(to:pts[0])
    for pt in pts.dropFirst() { p.line(to:pt) }
    color(rgb).setStroke()
    p.lineWidth=width
    p.stroke()
}
color(0x10192b).setFill()
NSRect(x:0,y:0,width:1080,height:520).fill()
let white = 0xf0f5ff, gray = 0xa2b5cd
text("SPX   /   "+String(format:"%.2f",f.price),34,451,34,white)
text(f.date+"     "+f.anchor_hm+"  →  "+f.horizon_end_hm+" ET",626,458,23,gray)
let span = max(0.1,f.paths.flatMap{$0.targets}.map{abs($0-f.price)}.max()!*1.14)
func y(_ v:Double)->Double { 252+167*(v-f.price)/span }
for i in -2...2 {
    let v = f.price+Double(i)*span/2
    line([NSPoint(x:130,y:y(v)),NSPoint(x:750,y:y(v))], i==0 ? 0x556680 : 0x293950, 1.6)
    text(String(format:"%.2f",v),25,y(v)-12,21,gray)
}
text(f.anchor_hm,125,24,22,gray)
text(f.horizon_end_hm,685,24,22,gray)
for (id,title,rgb) in [("up","上涨",0x44e1b7),("range","震荡",0xffca68),("down","下跌",0xff8497)] {
    let c = f.paths.first{$0.id==id}!
    var pts=[NSPoint(x:130,y:y(f.price))]
    for (t,v) in zip(f.horizon_steps,c.targets) {
        pts.append(NSPoint(x:130+620*t/f.horizon_steps.last!,y:y(v)))
    }
    line(pts,rgb,5)
    let pt=pts.last!
    color(rgb).setFill()
    NSBezierPath(ovalIn:NSRect(x:pt.x-7,y:pt.y-7,width:14,height:14)).fill()
    let row:Double = id=="up" ? 382 : id=="range" ? 252 : 122
    text(title+String(format:"   %.1f%%",100*c.weight),802,row+1,24,rgb)
    text(String(format:"%.2f",c.targets.last!),802,row-44,34,white)
}
text("情景权重 · 未校准",802,24,20,gray)
FileHandle.standardOutput.write(bitmap.representation(using:.png,properties:[:])!)
