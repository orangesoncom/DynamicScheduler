using System.Text;

namespace Scheduler.Core.Scheduling;

/// <summary>
/// Converts a 6-field cron expression (with seconds) into a human-readable description,
/// e.g. "*&#47;15 * * * * *" => "Every 15 seconds".
/// </summary>
public static class CronDescriber
{
    private static readonly string[] MonthNames =
    {
        "January", "February", "March", "April", "May", "June",
        "July", "August", "September", "October", "November", "December"
    };

    private static readonly string[] DayNames =
    {
        "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"
    };

    public static string Describe(string expression)
    {
        if (string.IsNullOrWhiteSpace(expression)) return "(empty expression)";

        var fields = expression.Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 6) return Fallback(expression);

        // Normalize Quartz-style '?' placeholders (valid only in day-of-month / day-of-week,
        // semantically equal to '*') so all pattern matching below works uniformly.
        fields = fields.Select((f, i) => f == "?" && i is 3 or 5 ? "*" : f).ToArray();

        var (sec, min, hour, dom, month, dow) = (fields[0], fields[1], fields[2], fields[3], fields[4], fields[5]);

        try
        {
            // 1. All wildcards
            if (IsAll(sec, min, hour, dom, month, dow))
                return "Every second";

            // 2. Stepped seconds: *\/n * * * * *
            if (IsStep(sec, out var secN) && IsAll(min, hour, dom, month, dow))
                return secN == 1 ? "Every second" : $"Every {secN} seconds";

            // 3. Every n minutes: 0 *\/n * * * *
            if (sec == "0" && IsStep(min, out var minN) && IsAll(hour, dom, month, dow))
                return minN == 1 ? "Every minute" : $"Every {minN} minutes";

            // 4. At a specific minute, every hour: 0 m * * * *
            if (sec == "0" && IsValue(min, out var atMin) && hour == "*" && IsAll(dom, month, dow))
                return $"Every hour at minute {atMin}";

            // 5. Every n hours: 0 0 *\/h * * *
            if (sec == "0" && min == "0" && IsStep(hour, out var hourN) && IsAll(dom, month, dow))
                return hourN == 1 ? "Every hour" : $"Every {hourN} hours";

            // 6. Time-of-day based: 0 m h dom month dow
            if (sec == "0" && IsValue(min, out var m) && IsValue(hour, out var h))
            {
                var time = $"{h:00}:{m:00}";
                var timeRange = TimeRange(hour, h);
                var timeDesc = timeRange ?? $"at {time}";

                // Day-of-week variants
                var dowDesc = DescribeDow(dow);
                if (dowDesc is not null && dom == "*" && IsAll(month))
                    return $"At {timeDesc.Substring(3)} {dowDesc}"; // "on ..." phrasing

                // Day-of-month variants
                if (dom != "*" && IsAll(month) && dow == "*")
                {
                    if (dom == "L") return $"On the last day of every month {timeDesc}";
                    if (IsValue(dom, out var d)) return $"On day {d} of every month {timeDesc}";
                }

                // Monthly variants: 0 m h dom month *  or  0 0 0 1 *\/mo *
                if (IsValue(dom, out var dd) && IsValue(month, out var mo) && dow == "*")
                    return $"At {time} on day {dd} of {MonthNames[mo - 1]}";

                if (dom == "1" && IsStep(month, out var moN) && dow == "*")
                    return moN == 1 ? $"On the 1st of every month {timeDesc}" : $"Every {moN} months on the 1st {timeDesc}";

                // Generic daily
                if (IsAll(dom, month, dow))
                    return $"Every day {timeDesc}";

                return $"At {time} (day-of-month: {dom}, month: {DescribeMonth(month)}, day-of-week: {dow})";
            }

            // 7. List values without fixed time: e.g. 0 0 9,18 * * *
            if (IsList(hour) && sec == "0" && IsValue(min, out var m2) && IsAll(dom, month, dow))
            {
                var times = hour.Split(',').Select(x => int.TryParse(x, out var hh) ? $"{hh:00}:{m2:00}" : x);
                return $"Every day at {string.Join(", ", times)}";
            }
        }
        catch
        {
            return Fallback(expression);
        }

        return Fallback(expression);
    }

    private static string Fallback(string expression) =>
        $"Cron: {expression}";

    // ---------- field helpers ----------

    private static bool IsAll(params string[] fields) => fields.All(f => f == "*");

    private static bool IsAll(string field) => field == "*";

    private static bool IsStep(string field, out int step)
    {
        step = 0;
        if (field.StartsWith("*/") && int.TryParse(field[2..], out var n) && n > 0) { step = n; return true; }
        if (field == "*") { step = 1; return true; }
        return false;
    }

    private static bool IsValue(string field, out int value)
    {
        return int.TryParse(field, out value) && value >= 0;
    }

    private static bool IsList(string field) => field.Contains(',') && field.Split(',').All(p => int.TryParse(p, out _));

    /// <summary>Handle hour ranges like "9-17" => "from 09:00 to 17:00".</summary>
    private static string? TimeRange(string hourField, int currentHour)
    {
        if (!hourField.Contains('-')) return null;
        var parts = hourField.Split('-');
        if (parts.Length == 2 && int.TryParse(parts[0], out var a) && int.TryParse(parts[1], out var b))
            return $"every hour from {a:00}:00 to {b:00}:00";
        return null;
    }

    private static string? DescribeDow(string dow)
    {
        var norm = NormalizeDow(dow);
        switch (norm)
        {
            case "*": return null;
            case "1-5": return "on weekdays (Mon–Fri)";
            case "0,6": return "on weekends (Sat–Sun)";
            case "6": return "every Saturday";
            case "0": return "every Sunday";
            default:
                if (norm.Contains(','))
                {
                    var days = norm.Split(',').Select(d => int.TryParse(d, out var n) && n is >= 0 and <= 6 ? DayNames[n] : d);
                    return $"on {string.Join(", ", days)}";
                }
                if (int.TryParse(norm, out var single) && single is >= 0 and <= 6)
                    return $"every {DayNames[single]}";
                return $"on day-of-week {dow}";
        }
    }

    private static string NormalizeDow(string dow)
    {
        // Map SUN-SAT names to numbers
        var names = new[] { "SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT" };
        var sb = new StringBuilder(dow.ToUpperInvariant());
        for (var i = 0; i < names.Length; i++)
            sb.Replace(names[i], i.ToString());
        return sb.ToString();
    }

    private static string DescribeMonth(string month)
    {
        if (month == "*") return "every month";
        if (month.Contains(','))
        {
            var months = month.Split(',').Select(m => int.TryParse(m, out var n) && n is >= 1 and <= 12 ? MonthNames[n - 1] : m);
            return string.Join(", ", months);
        }
        if (int.TryParse(month, out var mi) && mi is >= 1 and <= 12) return MonthNames[mi - 1];
        return month;
    }
}
