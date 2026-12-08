# Choose a representation for the question

Change one representation at a time and keep the comparison basis visible.
Match region, vintage and operating-period conventions, source edition, service
units, capacity basis and fuel boundary. Record any changes to those conditions
alongside the result.

| Research question | Choice to vary | What changes |
| --- | --- | --- |
| How much of each cohort remains available? | Fixed lifetime or annual survival, with either registered source schedule | Changes in retirement and surviving stock over time. Match physical survivors before comparing against installed-equivalent capacity. |
| How does timing affect the result? | Prospective closing or legacy opening conditions, reference year and source extension | Changes to the years represented by model periods or estimated from historical observations. |
| How much freedom does the optimizer have within a powertrain? | Separate unconstrained range variants, fixed within-family shares or one representative | Changes to technology choice and how consumption, cost and manufacturing emissions combine within a family. |
| How does charger representation affect requirements? | Aggregate profiles or annual aggregate/explicit charging | Hourly ceilings constrain timing. Exact explicit power shares can require additional capacity and annual throughput. |
| How sensitive are truck costs to the assumed vehicle mix? | [Optional truck weight calibration](technology.md#optional-truck-weight-calibration) | Fits investment and BEAN maintenance weights to the existing diesel cohort anchors using the smallest total share transfer. |
| How sensitive are operating and investment results? | Independently selected consumption and cost trajectories, demand scenario, or material choice | Changes to fuel use, prices, service demand or new-vehicle manufacturing emissions. |

The [scenario guide](../scenario_configuration.md#parameter-settings) lists
selectors and compatible combinations. For scientific methods, use the
[retirement](ageing.md), [technology](technology.md) and
[charging infrastructure](infrastructure.md) chapters.

## A recorded comparison of activity and energy

![Ontario activity and gasoline/diesel energy gaps under four utilization and efficiency cases](../assets/figures/comparison-activity-energy.svg)

*Figure comparison-activity-energy. Recorded Ontario 2025 reference with 2023 CEUD
energy held constant. Each panel compares activity with projected 2025 demand
and energy with the supported gasoline/diesel portion of CEUD. Heavy trucks use
the reviewed diesel-only class total. The dashed lines meet at joint closure.*

- **Grey circle** uses average historical utilization from 2017–2019 and 2022–2023.
- **Blue square** fits utilization to projected activity with baseline efficiencies.
- **Orange diamond** tests the utilization needed to match reported total class energy and shows the resulting gaps on the plotted gasoline/diesel boundary.
- **Green cross** keeps the blue case's activity and fits consumption to the gasoline/diesel balance.

The grey and blue marks nearly coincide for passenger and freight light trucks.
Changing utilization scales activity and energy together. The [optional
liquid-energy calibration](energy.md#optional-ceud-energy-calibration) applies a
common consumption multiplier to each supported class, preserving fitted
activity while closing its covered energy balance. The captured runs use the
earlier uniform 5 t medium-truck payload. The [figure
manifest](../assets/figures/manifest.json) records the matched builds.

## Interpret the checks

A current-backend database comparison matches keys and measures parameter
differences in their native units. The standard scenario tolerances are
$10^{-9}$ absolute and $10^{-6}$ relative. Differences in coverage, source
identity or capacity definitions require a separate explanation. A calibration
residual tests an accounting identity under shared inputs, and a model solve
tests whether the configured system can meet its constraints with the available
supply. Each supports a different conclusion.
