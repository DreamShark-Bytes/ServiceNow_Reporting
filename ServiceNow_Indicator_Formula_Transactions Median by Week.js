// Use GlideDateTime.getDayOfWeek() directly, since it returns 1=Monday, 2=Tuesday, ..., 7=Sunday
var dt  = new GlideDateTime(score_start);
var dow = parseInt(dt.getDayOfWeek(), 10); // 1=Monday, 2=Tuesday, ..., 7=Sunday
var median = 0;
// Only compute when score_start is Monday (dow == 1)
if (dow === 1) {
    var values  = [];
    var baseDay = new GlideDateTime(score_start);
    // 1) Loop i=0..6 to grab Monday (i=0) -> Sunday (i=6)
    for (var i = 0; i < 7; i++) {
        var dayToCheck = new GlideDateTime(baseDay);
        dayToCheck.addDays(i);
        var raw = pa.getScore($[[Transaction Volume (daily)]], dayToCheck);
        if (raw !== '' && raw !== null) {
            values.push(parseFloat(raw));
        }
    }
    // 2) Sort and compute true median of the seven values
    if (values.length > 0) {
        values.sort(function(a, b) {
            return a - b;
        });
        var n   = values.length;
        var mid = Math.floor(n / 2);
        median = (n % 2 === 1)
            ? values[mid]
            : (values[mid - 1] + values[mid]) / 2;
    }
}
// On Monday (dow=1) this returns the weekly median; on all other days it returns 0
median;