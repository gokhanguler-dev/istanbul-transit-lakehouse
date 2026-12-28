# What we tested: accidents and rain

Two obvious ideas were compared with the trips: accidents and rain. Most of the tests found
nothing. They are kept here because "we looked and did not find it" is also an answer, and so that
nobody has to ask the same question again.

| Question | Data | Result |
|---|---|---|
| Do trips take longer when there is an accident or a breakdown on the line? | 1 November - 6 December 2026, three lines | No visible average effect |
| Are more metrobus trips cancelled after a serious accident? | Idea from November and December, tested in October | Not confirmed |
| Are rainy days worse than dry days? | 1 October - 25 December 2026, whole city | Not confirmed |
| Do more buses leave late in rainy hours? | Idea from October - December, tested in September | Passed, but only just |
| Are more trips cancelled in rainy hours? | The same | Not confirmed |

## How we tested

- **Compare like with like.** A trip or an hour is compared with the same line or city at a similar
  time on other days.
- **Measure luck.** The accidents or the rain are moved to other times, and the same difference is
  calculated again. If a random place gives a difference of the same size often, the result means
  nothing.
- **Write the rule first.** An idea that came from one period is tested in another one, with a rule
  that was written before looking at the results.

"Points" below are percentage points.

## Accidents and breakdowns

Source: the traffic announcements of the city's traffic centre (see [Sources](#sources)). They have
a position, a start and an end time. An announcement was matched with a trip when it was within 150
metres of the route, in the same direction, and the bus was expected to pass while it was active.

| Line | Incidents | Trips | Change of trip duration |
|---|---:|---:|---:|
| 500T | 54 | 220 | +0.9% |
| 97 | 162 | 1,229 | +0.4% |
| 34AS (metrobus) | 537 | 10,132 | +0.2% |

All three are inside the range that random times give.

One signal looked interesting: on 34AS, cancellations were 3 points higher after serious accidents
between 1 November and 6 December. It was one of 45 comparisons, so it was tested again with the
data of October. There the difference was -0.2 points (39 accidents, 1,569 trips). The first signal
was probably luck, and it is not used.

## Rainy days

Source: hourly rainfall of a weather model, as an average of eight points in the city. It is
calculated, not measured, but it agrees well with the observations of the three airports (rank
correlation of the days: 0.86).

16 rainy days (5 mm or more between 06:00 and 23:00) were compared with dry days on the same weekday.
14 October, the day that gave the idea, and the public holiday on 28-29 October were left out.

| | Difference on rainy days | Share of random shifts with the same or a larger difference |
|---|---:|---:|
| Late | +0.5 points | 54% |
| Cancelled | +0.6 points | 10% |

The limit for "confirmed" was 2.5%.

**14 October** was an extreme day, not a normal rainy day: 64 mm of rain, twice as much as on the
next wettest day, and cancellations 10 points above similar days. One day cannot prove a rule.

## Rainy hours

Looking at single hours gave a new idea: from October to December, lateness was higher in hours with
more rain. September was not loaded yet, so it could be used as a test. The rule was written before
its trips were looked at: compare the hours with at least 0.5 mm of rain with dry hours at the same
time and weekday, at most 28 days away. There were 37 such hours on 7 days.

| | Difference in rainy hours | Share of random places with the same or a larger difference |
|---|---:|---:|
| Late | +6.3 points | 2.4% (limit: 2.5%) |
| Cancelled | +0.9 points | 14.3% |

By the rule, the effect on lateness is confirmed. We still treat it with care:

- It passed the limit by very little, with only seven rainy days.
- Traffic probably changes during September, when the holidays end. When only days from 14 September
  on are used for the comparison, the difference is +4.9 points and the share is 5.9%, which is above
  the limit.

Rain in another season would be a better test.

## Limits

- "Cancelled" is our reading of a status code that IETT does not explain.
- Accidents were compared for three lines only, because only their stop order is loaded.
- "Not confirmed" does not mean "no effect". A small effect can be hidden in this amount of data.

## Sources

- Traffic announcements: [IBB Open Data Portal](https://data.ibb.gov.tr/dataset/ulasim-yonetim-merkezi-trafik-duyurulari-verisi),
  IBB Open Data Licence.
- Rainfall: [Weather data by Open-Meteo.com](https://open-meteo.com/), model ECMWF IFS,
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), averaged for the city by us.
- Airport observations: [Iowa Environmental Mesonet](https://mesonet.agron.iastate.edu/).

The data was used for the analysis only. It is not part of the tables or of this repository.
