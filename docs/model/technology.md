# What changes when we choose different vehicles?

Range, powertrain, price, operating cost and manufacturing emissions describe
different attributes of the same represented vehicle. The backend shares relevant
composition weights across these attributes, while preserving each quantity's
physical and monetary meaning. A parameter comparison alone does not demonstrate
which technology an energy-system optimizer will choose.

## Range is a representation choice

!!! note "Assumption: transfer the registered range composition"
    [*EPA OMEGA*](https://github.com/USEPA/EPA_OMEGA_Model) MY2022 US sales and ranges
    provide the inherited BEV/PHEV range mix. The registered extract allocates BEVs to
    four range buckets and PHEVs to two. These are transferred Canadian/future weights,
    not observed future Canadian preferences.

| New-vehicle mode | Meaning for the model |
| --- | --- |
| `none` | Retain separate range technologies without the additional range-share constraint. |
| `new_capacity_shares` | Minimum shares sum to one within each family, fixing its range mix while leaving total BEV/PHEV adoption to the model. |
| `representative_archetype` | Replace the range alternatives with a weighted representative vehicle, carrying consumption, cost and embodied mass consistently. |

Existing PEV stock uses representative ranges under all three new-vehicle modes.
For range shares $\boldsymbol{w_r}$ and efficiencies $\boldsymbol{\eta_r}$ in the same service/energy units,

$$\eta_{rep}=\left(\sum_r\frac{w_r}{\eta_r}\right)^{-1},\qquad
P_{rep}=\sum_rw_rP_r,\qquad M_{rep}=\sum_rw_rM_r.$$

!!! warning "Aggregation limit: preserve total energy, inspect components"
    Consumption is averaged before inversion; prices $\boldsymbol{P}$ and embodied masses $\boldsymbol{M}$
    are additive per-vehicle attributes. Utilization, C2A, survival and lifetime must
    be compatible across ranges. PHEV total-energy conservation does not establish
    exact preservation of every per-vintage liquid/electric component under the
    shared horizon-mean blend representation.

!!! info "Recorded PHEV component approximation"
    In the recorded Ontario off/on pair, total-energy conservation passes and the
    maximum per-vintage PHEV component approximation is 0.05898% in both cases. The
    common calibration factor preserves that approximation in the recorded pair.

![Inherited range composition](../assets/figures/ldv-eff-3.svg)

*Figure ldv-eff-3. Sales weights describe the registered [EPA OMEGA](https://github.com/USEPA/EPA_OMEGA_Model) market and chosen
bucket definitions. Their sum-to-one check establishes allocation integrity,
not representativeness of Canadian or future sales.*

![Range-specific and representative purchase costs](../assets/figures/vehicle-cost-5.svg)

*Figure vehicle-cost-5. The Ontario car BEV illustration applies the same class
weights and currency basis to separate ranges and their [EPA OMEGA](https://github.com/USEPA/EPA_OMEGA_Model)-weighted cost.
Aggregation preserves weighted purchase cost while removing within-family range
choice. This arithmetic comparison is not a separate optimized scenario.*

## Purchase price and investment cost

!!! note "Cost basis: retail prices and manufacturing-cost proxies"
    [*NLR ATB*](https://atb.nlr.gov/transportation/2024/data) supplies source-year vehicle prices under separate technology trajectories.
    The backend applies reviewed retail-price-equivalent divisors: 1.5 for LDVs and
    1.2 for medium/heavy vehicles. The result is a manufacturing-cost proxy, not an
    observed factory cost. Retail MSRP remains the input to the repair model below.
    [*CER CEF*](https://www.cer-rec.gc.ca/en/data-analysis/canada-energy-future/) monetary factors express values in the selected common currency and dollar
    year; changing that year does not change the technology's source year.

!!! tip "Modeler note: compare compatible cost denominators"
    Road capacity is measured in thousand vehicles. Numerically, a price of 30,000
    CAD/vehicle becomes 30 million CAD per thousand vehicles. Keep this denominator
    distinct from non-road service-capacity costs and charger costs per GW.

![Selected investment-cost trajectories](../assets/figures/vehicle-cost-1.svg)

*Figure vehicle-cost-1. Source trajectories use a common displayed currency/year
and explicit class/technology selection. Crossings are properties of those source
assumptions, not evidence of optimized adoption. The cost notebook retains source
year, retail/manufacturing basis and aggregation evidence.*

!!! info "Diagnostic finding: source price crossings"
    The Mid source can price an FCEV below a long-range BEV in some LDV classes/years.
    This relationship is present in the selected [*NLR ATB*](https://atb.nlr.gov/transportation/2024/data) inputs;
    [*NLR ATB*'s fuel-cell assumptions](https://atb.nlr.gov/transportation/2024/fuel_cell_electric_vehicle_assumptions)
    explain their modeling basis without establishing the cause of each crossing.


### Optional truck weight calibration

With `efficiencies.mhdv_weight_calibration: true`, each region fits two mixes
for costing trucks. Medium-truck shares can move between gross weight classes,
with the share in each class split equally among its eligible freight vocations.
Heavy-truck shares can move between drayage, regional and long-haul vocations.
[Starting weights](vehicles.md#trucks-need-weight-haul-and-vocation-assumptions) ·
[Energy trajectory and cohort anchor](energy.md#trucks-and-the-observed-to-projected-bridge)

Let $p_i$ be the starting share of group $i$ and $c_i$ its ATB diesel consumption
in MJ/vehicle-km at the projection reference year. The target is the stock-weighted
CEUD diesel cohort rate. If it falls outside the range of the $c_i$, use the
nearest endpoint. For this attainable target $t$, choose shares $w_i$ that solve

$$\min_{w}\; \tfrac12\sum_i |w_i-p_i| \qquad
\text{subject to}\quad \sum_i w_i c_i=t,\quad \sum_i w_i=1,\quad w_i\ge 0.$$

The objective is the total share transferred. A single diesel target provides
limited evidence about the fleet mix, so the fit changes the starting shares only
as much as needed and reports any remaining gap to CEUD.

![Regional transfers of medium-truck weight-class shares and heavy-truck vocation shares](../assets/figures/mhdv-weight-calibration-shares.svg)

*Figure mhdv-weight-calibration-shares. Each cell gives the starting share (%)
above the diagonal and the fitted change (percentage points) below. In Ontario,
19.02 points move from Class 2/2b to Class 7. Among heavy trucks, all fitted
weight goes to the long-haul sleeper.*

![Diesel consumption histories, ATB truck aggregates and model vintage trajectories for Ontario, Quebec and BCT](../assets/figures/mhdv-weight-calibration-diesel.svg)

*Figure mhdv-weight-calibration-diesel. The dotted line traces the CEUD fleet
rate and the triangle marks the cohort target. Blue circles and green crosses
show ATB consumption with starting and fitted weights. Diamonds mark production
vintages, whose consumption trajectories use the starting weights.*

In the 2023 ATB Mid comparison, all ten medium-truck targets are attainable.
Ontario's aggregate rises from 6.13 to 7.27 MJ/vehicle-km. Heavy trucks reach
the target in BCT (British Columbia and the territories), New Brunswick, Nova
Scotia and Prince Edward Island. In Ontario, even the lowest-consuming vocation
uses 13.01 MJ/vehicle-km, 1.87 above the target. Five other regions also have a
target below the attainable range.

The fitted shares carry through to purchase and BEAN maintenance costs across
powertrains and vintages. A group's effect on investment cost depends on its
change in share and its price after currency and retail-price adjustments.

![Regional investment cost changes and baseline costs by truck class and powertrain for model vintage 2025](../assets/figures/mhdv-weight-calibration-investment.svg)

*Figure mhdv-weight-calibration-investment. The upper-right value is the 2025
vintage's starting cost in millions of 2020 CAD per thousand vehicles. The
lower-left value gives the fitted change in percent, with teal for increases
and purple for decreases. A dash marks an unrepresented powertrain. Ontario
diesel investment costs rise by 18.35% for medium trucks and 3.15% for heavy trucks.*

The [truck weight calibration notebook](../insights/mhdv_weight_calibration.py)
reports the weight transfers by region and shows the
[gasoline C2A sensitivity](activity.md#gasoline-medium-truck-c2a-sensitivity).

## Maintenance and repair

!!! warning "Empirical limit: warranty estimates and sparse age evidence"
    The complete age-dependent cost coefficients remain in registered source inputs
    and rules.
    The [*NLR ATB* cost methodology](https://atb.nlr.gov/transportation/2024/levelized_cost_of_driving_assumptions)
    incorporates [*Burnham et al. (2021)*, §3.5.4](https://publications.anl.gov/anlpubs/2021/05/167399.pdf).
    Its repair evidence comes from extended-warranty cost estimates, not directly
    observed repair bills. The ten-year evidence window, a reported year-six artifact
    and sparse alternative-powertrain observations limit extrapolation. Age $\boldsymbol{a}$
    changes repair burden, while
    powertrain-specific maintenance is added separately.

For LDV class $\boldsymbol{c}$ and powertrain $\boldsymbol{p}$, the implemented source relationship is

$$R_{acp}=s_c m_p b_{\min(a,14)}\exp(\beta P),\qquad
C^{MR}_{acp}=R_{acp}+M_p.$$

!!! note "Repair price basis and age limit"
    $\boldsymbol{R}$, $\boldsymbol{b}$ and $\boldsymbol{M}$ are in 2020 USD per vehicle-mile.
    $\boldsymbol{s_c}$ and $\boldsymbol{m_p}$ are dimensionless class and powertrain multipliers.
    $\boldsymbol{P}$ is retail MSRP rebased from 2022 to 2020 USD before the repair equation
    is evaluated, and $\boldsymbol{\beta}$ is expressed per 2020 USD. The price conversion uses
    the [*BEA U.S. GDP implicit price deflator*](https://downloads.regulations.gov/BOEM-2024-0037-0002/content.pdf).
    The age-14 coefficient is held for older ages. The model transfers U.S. repair behavior to Canadian vehicles.

For medium/heavy trucks, the registered [*ANL BEAN*](https://publications.anl.gov/anlpubs/2023/11/179337.pdf) relationship is

$$C^{MR}_{acp}=m_p(A_{cp}a+B_{cp}),$$

!!! warning "Empirical limit: truck coefficient age support"
    where $\boldsymbol{A}$ is source currency/(mile·year), $\boldsymbol{B}$ source currency/mile, and $\boldsymbol{a}$ years.
    The registered [*ANL BEAN*](https://publications.anl.gov/anlpubs/2023/11/179337.pdf) coefficients do not establish a validated age domain.
    [*Islam et al. (2022)*, §3.3](https://publications.anl.gov/anlpubs/2023/11/179337.pdf)
    describes the methodological basis; it does not independently validate future
    Canadian class/age costs. Missing
    vehicle-class evidence uses explicit proxies, not a fitted smoothing curve.

![Repair and maintenance by vehicle age](../assets/figures/vehicle-cost-3.svg)

*Figure vehicle-cost-3. Age-dependent source relationships are shown before service
normalization. The LDV terminal-age hold and transferred empirical basis are
modeling limitations, not independently measured Canadian trajectories.*

!!! tip "Modeler note: normalize operating costs to service"
    Convert cost per vehicle-km to cost per service-km by dividing by the applicable
    occupancy/payload. A cost in CAD/passenger-km or CAD/tonne-km is multiplied by 1,000
    to obtain million CAD per billion service-km. Prospective ages use period-end
    year minus the vintage's evidence year. Legacy ages subtract the vintage
    label from the period label. Costs apply only to operating vintages, including
    a partial final period. Calendar-year source series hold their last reviewed
    cost where a cohort operates beyond source coverage.

## Manufacturing emissions

[*ANL GREET*](https://greet.anl.gov/greet/versions.html) supplies vehicle-cycle
mass for materials, manufacture/assembly and end-of-life treatment, without
recycling credits in the selected scope. These are per-vehicle lifetime totals,
applied to new vehicles only. They are not annualized by mileage or lifetime and
are distinct from fuel-cycle and operating emissions.

!!! note "Assumption: held manufacturing evidence and material coverage"
    The source class shares and configured range weights aggregate the masses.
    CO2 uses kt per thousand vehicles. CH4 and N2O use tonnes per thousand vehicles.
    The registered 2025 simulation is held
    through the horizon. The lightweight-material selection applies only to LDVs.
    The saved range inputs affected by the known GREET glider selector mismatch
    are identical in the registered bank. Unequal source inputs require a reviewed
    correction before lightweight use. See
    [embodied-emission assumptions](../assumptions.md#emission_embodied).
