#if !NET
// .NET Standard 2.0 has no DateOnly or TimeOnly. These internal stand-ins let the shared
// source compile; callers on that target cannot pass or ask for them, so the branches that
// use them are never taken there.

namespace System
{
    internal readonly struct DateOnly
    {
        private readonly DateTime _date;
        private DateOnly(DateTime date) => _date = date.Date;
        public static DateOnly FromDateTime(DateTime dateTime) => new(dateTime);
        public DateTime ToDateTime(TimeOnly time) => _date + time.ToTimeSpan();
        public string ToString(string format, IFormatProvider? provider) => _date.ToString(format, provider);
        public override string ToString() => _date.ToString("yyyy-MM-dd");
    }

    internal readonly struct TimeOnly
    {
        private readonly TimeSpan _time;
        public TimeOnly(long ticks) => _time = new TimeSpan(ticks);
        public static TimeOnly MinValue => default;
        public static TimeOnly FromTimeSpan(TimeSpan time) => new(time.Ticks);
        public static TimeOnly FromDateTime(DateTime dateTime) => new(dateTime.TimeOfDay.Ticks);
        public TimeSpan ToTimeSpan() => _time;
        public string ToString(string format, IFormatProvider? provider) => (DateTime.MinValue + _time).ToString(format, provider);
        public override string ToString() => ToString("HH:mm:ss", null);
    }
}
#endif
