"""Code equivalent to clean step (STATA).

ref: https://github.com/owid/notebooks/blob/main/BastianHerre/democracy/scripts/vdem_row_do
"""

import numpy as np
from owid.catalog import Table

from etl.data_helpers import geo

# The three leadership offices, and for each the V-Dem flag giving the gender of whoever held it at
# any point during the year, plus the flag saying whether the office was filled through multi-party
# elections. Used to build the "ever had a woman leader" indicators.
OFFICES = {
    "hos": {"gender": "v2exfemhos", "elected": "v2elmulpar_osp_hos"},
    "hog": {"gender": "v2exfemhog", "elected": "v2elmulpar_osp_hog"},
    "hoe": {"gender": "femhoe_owid", "elected": "electmulpar_hoe_row_owid"},
}


def _column_anytime(office: str) -> str:
    """Name of the working column holding the gender of an office's holder at any point in the year."""
    return f"wom_{office}_anytime"


def run(tb: Table, country_mapping_path) -> Table:
    # %% Initial cleaning
    tb = initial_cleaning(tb)

    # While the head-of-government indicators generally should refer to the one in office on December 31, v2exfemhog seems to (occasionally?) refer to other points during the year. For most purposes, it makes sense to consistently refer to December 31, so I am recoding here.
    # NOTE: one can double check these here at https://worldstatesmen.org/
    tb = add_female_flag_31d(tb)
    # There are some errors in `v2exfemhog` and `v2exfemhos`.
    tb = correct_female_flag(tb)

    # Harmonize country names
    tb = geo.harmonize_countries(df=tb, countries_file=country_mapping_path)

    # Sort
    tb = tb.sort_values(["country", "year"])

    # %% Create expanded and refined Regimes of the World indicator
    # (L76-L94) Create indicators for multi-party elections, and free and fair elections
    tb = estimate_mulpar_indicators(tb)
    # (L96-L109) Create indicators for multi-party executive elections, and multi-party executive elections with imputed values between election-years:
    tb = estimate_ex_indicators(tb)
    # (L109-L122) Create indicators for multi-party legislative elections, and multi-party legislative elections with imputed values between election-years
    tb = estimate_leg_indicators(tb)
    # Estimate an indicator for whether a country held a national election in a given year (i.e. it should = 1 IF v2eltype_0 = 1 OR v2eltype_1 = 1 OR v2eltype_4 = 1 OR v2eltype_5 = 1 OR v2eltype_6 = 1 OR v2eltype_7 = 1; it should = 0 if all of those = 0)
    tb = estimate_national_election(tb)
    # (L122-L141) Create indicators for multi-party head of state elections with imputed values between election-years
    tb = estimate_hos_indicators(tb)
    # (L141-L167) Create indicators for multi-party head of government elections with imputed values between election-years
    tb = estimate_hog_indicators(tb)
    # (L167-L175) Create indicators for multi-party executive and legislative elections with imputed values between election-years
    tb = estimate_exleg_indicators(tb)
    # (L177-L201) Create indicator for multi-party head of executive elections with imputed values between election-years
    tb = estimate_hoe_indicators(tb)
    # (L202-L300) Create dichotomous indicators for classification criteria
    tb = estimate_dichotomous_indicators(tb)
    # (L302-L314) Create indicators for Regimes of the World with expanded coverage and minor changes to coding
    tb = estimate_row_indicators(tb)

    # %% (L322-L389) Compare our and standard RoW coding
    tb = compare_with_row_coding(tb)

    # %% (L389-L401) Finalize expanded and refined Regimes of the World indicator with ambiguous categories
    tb = add_regime_amb_row(tb)
    # (L419-L424) Create reduced version of political regimes, only distinguishing between closed autocracies, electoral autocracies, and electoral democracies (including liberal democracies)
    tb["regime_redux_row_owid"] = tb["regime_row_owid"].replace({3: 2})

    # %% Drop and rename columns
    # (L416) Drop irrelevant columns now
    tb = drop_columns(tb)
    # (L427-L669) Rename columns of interest
    tb = rename_columns(tb)

    # %% Ratio as share (share of adult citizens with vote right)
    tb["suffr_vdem"] = tb["suffr_vdem"] * 100

    # %% Gender indicators (1)
    # Create variable identifying gender of chief executive
    tb = estimate_gender_hoe_indicator(tb)
    # Estimate gender of HOG. Basically, when missing and HOS=HOG, then use the gender of HOS.
    tb.loc[(tb["wom_hos_vdem"].notna()) & (tb["v2exhoshog"] == 1), "wom_hog_vdem"] = tb["wom_hos_vdem"]
    # Same, for the flags that refer to any point during the year rather than to December 31.
    tb = estimate_gender_leaders_anytime(tb)
    tb = tb.drop(columns=["v2exhoshog"])

    # %% Gender indicators (2)
    # Estimate if a country ever had a female HOS, HOG or HOE (and whether she was elected)
    tb = estimate_ever_female_indicators(tb)

    return tb


def initial_cleaning(tb: Table) -> Table:
    """Initial data cleaning."""
    # Drop superfluous observations
    tb = tb.loc[~((tb["country"] == "Italy") & (tb["year"] == 1861))]
    tb.loc[(tb["country"] == "Piedmont-Sardinia") & (tb["year"] == 1861), "country"] = "Italy"

    # Assign historical names
    tb["country"] = tb["country"].astype("string")
    tb.loc[(tb["country"] == "Yemen") & (tb["year"] <= 1990) & (tb["year"] >= 1918), "country"] = "Yemen Arab Republic"
    tb.loc[(tb["country"] == "Vietnam") & (tb["year"] <= 1975) & (tb["year"] >= 1945), "country"] = (
        "Democratic Republic of Vietnam"
    )
    tb.loc[(tb["country"] == "Germany") & (tb["year"] <= 1990) & (tb["year"] >= 1949), "country"] = "West Germany"
    tb["country"] = tb["country"].astype("category")

    # Goemans et al.'s (2009) Archigos dataset, rulers.org, and worldstatesmen.org identify non-elected General Raoul Cédras as the de-facto leader of Haiti from 1991 until 1994.
    tb.loc[(tb["country"] == "Haiti") & (tb["year"] >= 1991) & (tb["year"] <= 1993), "v2exnamhos"] = "Raoul Cédras"
    tb.loc[(tb["country"] == "Haiti") & (tb["year"] >= 1991) & (tb["year"] <= 1993), "v2ex_hosw"] = 1
    tb.loc[(tb["country"] == "Haiti") & (tb["year"] >= 1991) & (tb["year"] <= 1993), "v2ex_hogw"] = 0
    tb.loc[(tb["country"] == "Haiti") & (tb["year"] >= 1991) & (tb["year"] <= 1993), "v2exaphogp"] = 0
    return tb


def add_female_flag_31d(tb: Table) -> Table:
    """While the head-of-government indicators generally should refer to the one in office on December 31, v2exfemhog seems to (occasionally?) refer to other points during the year. For most purposes, it makes sense to consistently refer to December 31, so I am recoding here.

    To make this distinction, we create two new indicators: v2exfemhog_31d and v2exfemhos_31d, with the corrections.
    """
    ## HOG
    # Moldova
    # Moldova: 2019 Male
    # Mali: 2012 Male
    # Canada: 1993-2002 Male
    # Norway: 1981-1985 Male
    # Ukraine: 2005 Male
    ###########:
    # HOS
    # Gabon: 2009-2022
    # China: 1908-1911 Male
    # Mauritius: 2012-2014 Male
    # Israel: 2007-2013 Male
    # Thailand: 1873-1909 Male
    # Lesotho: Male for ""
    col = "v2exfemhog_31d"
    # col = ["year", "country", col]
    tb[col] = tb["v2exfemhog"].copy()
    tb.loc[tb["v2exnamhog"] == "Diango Cissoko", col] = 0
    tb.loc[tb["v2exnamhog"] == "Ion Chicu", col] = 0
    tb.loc[tb["v2exnamhog"] == "Joseph Jacques Jean Chrétien", col] = 0
    tb.loc[tb["v2exnamhog"] == "KåreIsaachsen Willoch", col] = 0
    tb.loc[tb["v2exnamhog"] == "YuriiIvanovych Yekhanurov", col] = 0
    ## HOS
    col = "v2exfemhos_31d"
    # col = ["year", "country", "v2exfemhos"]
    tb[col] = tb["v2exfemhos"].copy()
    tb.loc[tb["v2exnamhos"] == "Ali Ben Bongo Ondimba", col] = 0
    tb.loc[tb["v2exnamhos"] == "Chulalongkorn (Rama V)", col] = 0
    tb.loc[tb["v2exnamhos"] == "Dieudonné François Joseph Marie Reste", col] = 0
    tb.loc[tb["v2exnamhos"] == "Letsie III", col] = 0
    tb.loc[tb["v2exnamhos"] == 'Miguel I "o Rei Absoluto"', col] = 0
    tb.loc[tb["v2exnamhos"] == "Moshoeshoe II", col] = 0
    tb.loc[tb["v2exnamhos"] == "Prince Zaifeng", col] = 0
    tb.loc[tb["v2exnamhos"] == "Rajkeswur Purryag", col] = 0
    tb.loc[tb["v2exnamhos"] == "Shimon Peres", col] = 0

    return tb


def correct_female_flag(tb: Table) -> Table:
    """v2exfemhos and v2exfemhog refer to whether the country had a female hog/hos during the year. There are some errors in V-Dem, so we correct them here."""
    ## HOG
    # Moldova: 2019: Female
    # Canada: 1993: Female
    # Norway:: 1981 Female
    # Ukraine:: 2005 Female
    ###########
    # HOS
    # Gabon: 2009
    # China: 1908 Female
    # Mauritius: 2012 Female
    # Israel: 2007 Female
    # Thailand: 1873-1909 Male, 1897 Female
    # Lesotho: 1990, 1996, 1960, 1970 Female
    # Ivory Coast: 1932 male (for "Dieudonné François Joseph Marie Reste")

    # NOTE: Mali 2012 is not corrected here: V-Dem's 1 is right for "at any point in the year" (Cissé Mariam Kaïdama Sidibé was prime minister until March 2012). Only the December 31 flag (add_female_flag_31d) sets it to 0.
    ## HOS
    tb.loc[(tb["year"] == 1990) & (tb["country"] == "Lesotho"), "v2exfemhos"] = 1
    tb.loc[(tb["year"] == 1932) & (tb["country"] == "Ivory Coast"), "v2exfemhos"] = 0

    # Women V-Dem codes as men. Each was in office on December 31, so both the any-point and the December 31 flags change.
    women_coded_as_men = [
        # V-Dem names her as head of government.
        ("v2exfemhog", "Latvia", [2014, 2015]),  # Laimdota Straujuma
        # V-Dem names her as head of state.
        ("v2exfemhos", "Moldova", [2020]),  # Maia Sandu, from December 24
        ("v2exfemhos", "Mongolia", [1953]),  # Sükhbaataryn Yanjmaa, acting
        # V-Dem codes the Swiss president's gender in every other year.
        ("v2exfemhos", "Switzerland", [2024]),  # Viola Amherd
        # Collective heads of state with women members and no single most powerful member, which V-Dem's codebook codes as female.
        ("v2exfemhos", "Bosnia and Herzegovina", [2022, 2023, 2024, 2025]),  # Željka Cvijanović
        ("v2exfemhos", "China", [1968, 1969, 1970, 1971, 1976, 1977]),  # Soong Ching-ling
        ("v2exfemhos", "Sudan", [2019, 2020]),  # Sovereignty Council
    ]
    for column, country, years in women_coded_as_men:
        mask = (tb["country"] == country) & tb["year"].isin(years)
        assert mask.sum() == len(years), f"Expected {len(years)} rows for {country} {years}, found {mask.sum()}."
        # Fails once V-Dem fixes the error, so the correction can be dropped.
        assert (tb.loc[mask, [column, f"{column}_31d"]] == 0).all().all(), (
            f"V-Dem no longer codes {country} {years} ({column}) as a man: remove the correction."
        )
        tb.loc[mask, [column, f"{column}_31d"]] = 1

    # Philippines 1986: V-Dem keeps Cesar Virata (prime minister until February) as head of government, but from March Corazon Aquino held both offices. Code her as both, as V-Dem does from 1987: the head-of-government columns are left empty and filled from the head of state downstream.
    mask = (tb["country"] == "Philippines") & (tb["year"] == 1986)
    assert (
        (mask.sum() == 1)
        and (tb.loc[mask, "v2exhoshog"] == 0).all()
        and (tb.loc[mask, "v2exnamhog"] == "Cesar Enrique Aguinaldo Virata").all()
    ), "V-Dem no longer codes Cesar Virata as head of government of the Philippines in 1986: remove the correction."
    tb.loc[mask, "v2exhoshog"] = 1
    tb.loc[mask, ["v2exnamhog", "v2exfemhog", "v2exfemhog_31d"]] = None

    return tb


def estimate_mulpar_indicators(tb: Table) -> Table:
    """Create indicators for multi-party elections, and free and fair elections."""
    columns = {
        # Create indicators for multi-party elections with imputed values between election-years
        "v2elmulpar_osp": "v2elmulpar_osp",
        "v2elmulpar_osp_codehigh": "v2elmulpar_osp_high",
        "v2elmulpar_osp_codelow": "v2elmulpar_osp_low",
        # Create indicators for free and fair elections with imputed values between election-years
        # NOTE: The original Stata script (L90, L93) builds the high and low versions from the central estimate, which looks like a typo; we use the bounds, as for multi-party elections.
        "v2elfrfair_osp": "v2elfrfair_osp",
        "v2elfrfair_osp_codehigh": "v2elfrfair_osp_high",
        "v2elfrfair_osp_codelow": "v2elfrfair_osp_low",
    }
    columns_old = list(columns.keys())
    columns_new = list(columns.values())

    ## Carry indicators forward when there are regularly scheduled national elections on course, as stipulated by election law or well-established precedent
    tb[columns_new] = tb[columns_old].copy()
    tb = fill_from_previous_year(tb, columns_new, tb["v2x_elecreg"] == 1)
    return tb


def fill_from_previous_year(tb: Table, columns: list[str], condition) -> Table:
    """Fill missing values with the previous year's value, in years where `condition` holds.

    This is Stata's `replace x = l.x if x == . & condition`: the value is carried forward one year at a time, so the chain stops at any year where the condition doesn't hold (e.g. elections were suspended) or that doesn't follow the previous year. A pandas `ffill()` would instead skip over those years and reach back to the last value before the break.

    Expects `tb` sorted by country and year.
    """
    follows_previous_year = (tb.groupby("country", observed=True)["year"].diff() == 1).fillna(False)
    can_fill = (condition.fillna(False) & follows_previous_year).astype(bool)
    for column in columns:
        while True:
            previous = tb.groupby("country", observed=True)[column].shift(1)
            to_fill = tb[column].isna() & previous.notna() & can_fill
            if not to_fill.any():
                break
            tb.loc[to_fill, column] = previous[to_fill]
    return tb


def estimate_ex_indicators(tb: Table) -> Table:
    """Create indicators for multi-party executive elections, and multi-party executive elections with imputed values between election-years."""
    # A missing election type counts as no election, as in Stata (where `. == 1` is false).
    MASK_PRESIDENTIAL = ((tb["v2eltype_6"] == 1) | (tb["v2eltype_7"] == 1)).fillna(False).astype(bool)
    columns = {
        "v2elmulpar_osp": "v2elmulpar_osp_ex",
        "v2elmulpar_osp_codehigh": "v2elmulpar_osp_ex_high",
        "v2elmulpar_osp_codelow": "v2elmulpar_osp_ex_low",
    }
    columns_old = list(columns.keys())
    columns_new = list(columns.values())
    tb[columns_new] = tb[columns_old].copy()
    tb.loc[~MASK_PRESIDENTIAL, columns_new] = np.nan

    ## Carry indicators forward when there are regularly scheduled national elections on the executive on course, as stipulated by election law or well-established precedent
    tb = fill_from_previous_year(tb, columns_new, tb["v2xex_elecreg"] == 1)
    return tb


def estimate_leg_indicators(tb: Table) -> Table:
    """Create indicators for multi-party legislative elections, and multi-party legislative elections with imputed values between election-years."""
    ## v2eltype_4 and v2eltype_5 excluded in Marcus Tannenberg and Anna Lührmann's Stata code; included here to align coding with code in V-Dem's data pipeline.
    ## A missing election type counts as no election, as in Stata (where `. == 1` is false).
    MASK_LEG = (
        ((tb["v2eltype_0"] == 1) | (tb["v2eltype_1"] == 1) | (tb["v2eltype_4"] == 1) | (tb["v2eltype_5"] == 1))
        .fillna(False)
        .astype(bool)
    )
    columns = {
        "v2elmulpar_osp": "v2elmulpar_osp_leg",
        "v2elmulpar_osp_codehigh": "v2elmulpar_osp_leg_high",
        "v2elmulpar_osp_codelow": "v2elmulpar_osp_leg_low",
    }
    columns_old = list(columns.keys())
    columns_new = list(columns.values())
    tb[columns_new] = tb[columns_old].copy()
    tb.loc[~MASK_LEG, columns_new] = np.nan

    ## Carry indicators forward when there are regularly scheduled national elections on the legislature on course, as stipulated by election law or well-established precedent
    tb = fill_from_previous_year(tb, columns_new, tb["v2xlg_elecreg"] == 1)
    return tb


def estimate_national_election(tb: Table) -> Table:
    """Estimate an indicator for whether a country held a national election in a given year."""
    columns = [
        "v2eltype_0",
        "v2eltype_1",
        "v2eltype_4",
        "v2eltype_5",
        "v2eltype_6",
        "v2eltype_7",
    ]
    mask_1 = tb[columns].sum(axis=1) >= 1
    # mask_na = tb[columns].notna().all(axis=1)
    # Create new column
    colname = "held_national_election"
    tb[colname] = 0
    # tb[colname] = np.nan
    tb.loc[mask_1, colname] = 1
    # tb.loc[~mask_1 & mask_na, colname] = 0
    # Copy metadata
    tb[colname] = tb[colname].copy_metadata(tb["v2eltype_0"]).astype("Int64")
    return tb


def estimate_hos_indicators(tb: Table) -> Table:
    """Create indicators for multi-party head of state elections with imputed values between election-years."""

    def _set_mulpar_hos(tb: Table, column_new: str, column_ex: str, column_leg: str) -> Table:
        # Initialize new column
        tb[column_new] = 0
        tb.loc[tb["v2x_elecreg"].isna(), column_new] = np.nan
        # Define mask
        mask = (
            # Marcus Tannenberg does not know why electoral regime used as filter instead of relative power of heads of state and government as filter, as above; Anna Lührmann wrote this code. Using electoral regime as filter for this and all following variables yields identical coding.
            (
                # If head of state is directly elected, elections for executive must be multi-party.
                (tb["v2expathhs"] == 7) & (tb["v2xex_elecreg"] == 1) & (tb[column_ex] > 1) & (tb[column_ex].notna())
            )
            | (
                # If head of state is appointed by legislature, elections for legislature must be multi-party.
                (tb["v2expathhs"] == 6) & (tb["v2xlg_elecreg"] == 1) & (tb[column_leg] > 1) & (tb[column_leg].notna())
            )
            |
            # It is unclear why v2elmulpar_osp_ex and not v2elmulpar_osp_leg is used, if this is about legislative elections; this seems to be an error, which is why I use the following code instead
            (
                # If head of state is appointed otherwise, but approval by the legislature is necessary, elections for legislature must be multi-party.
                (tb["v2ex_legconhos"] == 1)
                & (tb["v2xlg_elecreg"] == 1)
                & (tb[column_leg] > 1)
                & (tb[column_leg].notna())
            )
        )
        # Set 1 when mask is True
        tb.loc[mask, column_new] = 1

        return tb

    tb = _set_mulpar_hos(tb, "v2elmulpar_osp_hos", "v2elmulpar_osp_ex", "v2elmulpar_osp_leg")
    tb = _set_mulpar_hos(tb, "v2elmulpar_osp_hos_high", "v2elmulpar_osp_ex_high", "v2elmulpar_osp_leg_high")
    tb = _set_mulpar_hos(tb, "v2elmulpar_osp_hos_low", "v2elmulpar_osp_ex_low", "v2elmulpar_osp_leg_low")

    return tb


def estimate_hog_indicators(tb: Table) -> Table:
    """Create indicators for multi-party head of government elections with imputed values between election-years."""

    def _set_mulpar_hog(tb: Table, column_new: str, column_ex: str, column_leg: str, column_hos: str) -> Table:
        # Initialize new column
        tb[column_new] = 0
        tb.loc[tb["v2x_elecreg"].isna(), column_new] = np.nan
        # Define mask
        # NOTE: every branch below asks how the head of GOVERNMENT came to office, so it reads
        # `v2expathhg`. Until 2026 these branches read `v2expathhs`, the head of state's route,
        # which is what the head-of-state function above legitimately uses.
        mask = (
            (
                # If head of government is directly elected, elections for executive must be multi-party.
                (tb["v2expathhg"] == 8) & (tb["v2xex_elecreg"] == 1) & (tb[column_ex] > 1) & (tb[column_ex].notna())
            )
            | (
                # If head of government is appointed by legislature, elections for legislature must be multi-party.
                (tb["v2expathhg"] == 7) & (tb["v2xlg_elecreg"] == 1) & (tb[column_leg] > 1) & (tb[column_leg].notna())
            )
            | (
                # If head of government is appointed by the head of state, elections for the head of state must be multi-party.
                (tb["v2expathhg"] == 6) & (tb[column_hos] == 1)
            )
            |
            # If head of government is appointed otherwise, but approval by the legislature is necessary, elections for legislature must be multi-party.
            ((tb["v2ex_legconhog"] == 1) & (tb["v2xlg_elecreg"] == 1) & (tb[column_leg] > 1) & (tb[column_leg].notna()))
        )
        # Set 1 when mask is True
        tb.loc[mask, column_new] = 1

        # Where one person is both head of state and head of government, V-Dem leaves every
        # head-of-government column empty, so `v2expathhg` is missing and none of the branches above
        # can fire. That person is the head of government, so carry their head-of-state value over —
        # the same thing the chief-executive indicator below does for this case.
        mask_same_person = (tb["v2exhoshog"] == 1) & (tb[column_hos].notna())
        tb.loc[mask_same_person, column_new] = tb.loc[mask_same_person, column_hos]

        return tb

    tb = _set_mulpar_hog(tb, "v2elmulpar_osp_hog", "v2elmulpar_osp_ex", "v2elmulpar_osp_leg", "v2elmulpar_osp_hos")
    tb = _set_mulpar_hog(
        tb, "v2elmulpar_osp_hog_high", "v2elmulpar_osp_ex_high", "v2elmulpar_osp_leg_high", "v2elmulpar_osp_hos_high"
    )
    tb = _set_mulpar_hog(
        tb, "v2elmulpar_osp_hog_low", "v2elmulpar_osp_ex_low", "v2elmulpar_osp_leg_low", "v2elmulpar_osp_hos_low"
    )
    return tb


def estimate_exleg_indicators(tb: Table) -> Table:
    """Create indicators for multi-party executive and legislative elections with imputed values between election-years."""

    def _set_mulpar_exleg(tb: Table, column_new: str, column_ex: str, column_leg: str) -> Table:
        # Iniitalize new column
        tb[column_new] = 0
        tb.loc[tb["v2ex_hosw"].isna(), column_new] = np.nan

        tb.loc[
            (tb["v2xlg_elecreg"] == 1)
            & (tb["v2xex_elecreg"] == 1)
            & (tb[column_ex] > 1)
            & (tb[column_ex].notna())
            & (tb[column_leg] > 1)
            & (tb[column_leg].notna()),
            column_new,
        ] = 1
        return tb

    tb = _set_mulpar_exleg(tb, "v2elmulpar_osp_exleg", "v2elmulpar_osp_ex", "v2elmulpar_osp_leg")
    tb = _set_mulpar_exleg(tb, "v2elmulpar_osp_exleg_high", "v2elmulpar_osp_ex_high", "v2elmulpar_osp_leg_high")
    tb = _set_mulpar_exleg(tb, "v2elmulpar_osp_exleg_low", "v2elmulpar_osp_ex_low", "v2elmulpar_osp_leg_low")

    return tb


def estimate_hoe_indicators(tb: Table) -> Table:
    """Create indicator for multi-party head of executive elections with imputed values between election-years."""

    def _set_mulpar_hoe(tb: Table, column_new: str, column_hos: str, column_hog: str) -> Table:
        # Iniitalize new column
        tb[column_new] = 0
        tb.loc[tb["v2ex_hosw"].isna(), column_new] = np.nan

        # If head of state is more powerful than head of government, head of state is the head of the executive
        tb.loc[(tb["v2ex_hosw"] <= 1) & (tb["v2ex_hosw"] > 0.5), column_new] = tb[column_hos]
        # If head of state is as or less powerful than head of government, head of government is the head of the executive
        tb.loc[tb["v2ex_hosw"] <= 0.5, column_new] = tb[column_hog]

        # Some values of v2ex_hosw are missing, and using v2exhoshog and v2ex_hogw as well improves coverage; Marcus Lührmann agrees with the addition; I therefore add the next two lines
        ## 1st condition: If head of state is also head of government, they are the head of the executive.
        ## 2nd condition: If head of government is less powerful than head of state, head of state must be more powerful than head of government.
        mask = (tb["v2exhoshog"] == 1) | (tb["v2ex_hogw"] == 0)
        tb.loc[mask, column_new] = tb.loc[mask, column_hos]

        return tb

    tb = _set_mulpar_hoe(tb, "v2elmulpar_osp_hoe", "v2elmulpar_osp_hos", "v2elmulpar_osp_hog")
    tb = _set_mulpar_hoe(tb, "v2elmulpar_osp_hoe_high", "v2elmulpar_osp_hos_high", "v2elmulpar_osp_hog_high")
    tb = _set_mulpar_hoe(tb, "v2elmulpar_osp_hoe_low", "v2elmulpar_osp_hos_low", "v2elmulpar_osp_hog_low")

    return tb


def estimate_dichotomous_indicators(tb: Table) -> Table:
    """Create dichotomous indicators for classification criteria."""

    def _set_dich(
        tb: Table,
        column_new: str,
        column_condition: str,
        low: float | None = None,
        mid: float | None = None,
        up: float | None = None,
    ) -> Table:
        tb[column_new] = np.nan

        if up is not None:
            tb.loc[(tb[column_condition] >= low) & (tb[column_condition] <= mid), column_new] = 0
        else:
            tb.loc[tb[column_condition] <= mid, column_new] = 0

        if up is not None:
            tb.loc[(tb[column_condition] > mid) & (tb[column_condition] <= up), column_new] = 1
        else:
            tb.loc[tb[column_condition] > mid, column_new] = 1

        return tb

    # relative to V-Dem/RoW, = added to v2elmulpar_osp_leg < 1, even if v2elmulpar_osp_leg != 1 for all observations, for possible future iterations.
    tb = _set_dich(tb, "v2x_polyarchy_dich", "v2x_polyarchy", 0, 0.5, 1)
    tb = _set_dich(tb, "v2x_polyarchy_high_dich", "v2x_polyarchy_codehigh", 0, 0.5, 1)
    tb = _set_dich(tb, "v2x_polyarchy_low_dich", "v2x_polyarchy_codelow", 0, 0.5, 1)
    # L215
    tb = _set_dich(tb, "v2elfrfair_osp_dich", "v2elfrfair_osp", 0, 2)
    tb = _set_dich(tb, "v2elfrfair_osp_high_dich", "v2elfrfair_osp_high", 0, 2)
    tb = _set_dich(tb, "v2elfrfair_osp_low_dich", "v2elfrfair_osp_low", 0, 2)
    # L227
    tb = _set_dich(tb, "v2elmulpar_osp_dich", "v2elmulpar_osp", 0, 2)
    tb = _set_dich(tb, "v2elmulpar_osp_high_dich", "v2elmulpar_osp_high", 0, 2)
    tb = _set_dich(tb, "v2elmulpar_osp_low_dich", "v2elmulpar_osp_low", 0, 2)
    # L239
    tb = _set_dich(tb, "v2x_liberal_dich", "v2x_liberal", 0, 0.8, 1)
    tb = _set_dich(tb, "v2x_liberal_high_dich", "v2x_liberal_codehigh", 0, 0.8, 1)
    tb = _set_dich(tb, "v2x_liberal_low_dich", "v2x_liberal_codelow", 0, 0.8, 1)
    # L251
    tb = _set_dich(tb, "v2clacjstm_osp_dich", "v2clacjstm_osp", mid=3)
    tb = _set_dich(tb, "v2clacjstm_osp_high_dich", "v2clacjstm_osp_codehigh", mid=3)
    tb = _set_dich(tb, "v2clacjstm_osp_low_dich", "v2clacjstm_osp_codelow", mid=3)
    # L263
    tb = _set_dich(tb, "v2clacjstw_osp_dich", "v2clacjstw_osp", mid=3)
    tb = _set_dich(tb, "v2clacjstw_osp_high_dich", "v2clacjstw_osp_codehigh", mid=3)
    tb = _set_dich(tb, "v2clacjstw_osp_low_dich", "v2clacjstw_osp_codelow", mid=3)
    # L275
    tb = _set_dich(tb, "v2cltrnslw_osp_dich", "v2cltrnslw_osp", mid=3)
    tb = _set_dich(tb, "v2cltrnslw_osp_high_dich", "v2cltrnslw_osp_codehigh", mid=3)
    tb = _set_dich(tb, "v2cltrnslw_osp_low_dich", "v2cltrnslw_osp_codelow", mid=3)
    # L287: relative to V-Dem/RoW, I added v2elmulpar_osp_leg < ., as otherwise v2elmulpar_osp_leg_dich = 1 if v2elmulpar_osp_leg > 1.
    tb = _set_dich(tb, "v2elmulpar_osp_leg_dich", "v2elmulpar_osp_leg", mid=1)
    tb = _set_dich(tb, "v2elmulpar_osp_leg_high_dich", "v2elmulpar_osp_leg_high", mid=1)
    tb = _set_dich(tb, "v2elmulpar_osp_leg_low_dich", "v2elmulpar_osp_leg_low", mid=1)
    return tb


def estimate_row_indicators(tb: Table) -> Table:
    """Create indicators for Regimes of the World with expanded coverage and minor changes to coding."""
    column_new = "regime_row_owid"
    tb[column_new] = np.nan

    # Replace regime_row_owid based on conditions
    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 1) & (tb["v2elmulpar_osp_dich"] == 1) & (tb["v2x_polyarchy_dich"] == 1))
        & (
            (tb["v2x_liberal_dich"] == 1)
            & (tb["v2clacjstm_osp_dich"] == 1)
            & (tb["v2clacjstw_osp_dich"] == 1)
            & (tb["v2cltrnslw_osp_dich"] == 1)
        ),
        column_new,
    ] = 3

    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 1) & (tb["v2elmulpar_osp_dich"] == 1) & (tb["v2x_polyarchy_dich"] == 1))
        & (
            (tb["v2x_liberal_dich"] == 0)
            | (tb["v2clacjstm_osp_dich"] == 0)
            | (tb["v2clacjstw_osp_dich"] == 0)
            | (tb["v2cltrnslw_osp_dich"] == 0)
        ),
        column_new,
    ] = 2

    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 0) | (tb["v2elmulpar_osp_dich"] == 0) | (tb["v2x_polyarchy_dich"] == 0))
        & ((tb["v2elmulpar_osp_hoe"] == 1) & (tb["v2elmulpar_osp_leg_dich"] == 1)),
        column_new,
    ] = 1

    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 0) | (tb["v2elmulpar_osp_dich"] == 0) | (tb["v2x_polyarchy_dich"] == 0))
        & ((tb["v2elmulpar_osp_hoe"] == 0) | (tb["v2elmulpar_osp_leg_dich"] == 0)),
        column_new,
    ] = 0

    # Previous coding rules allow for some observations being coded as electoral democracies even though they have a chief executive who neither meets the criteria for direct or indirect election, nor for being dependent on the legislature.
    # I do not change the coding for these observations because I presume that the criteria for electoral democracy overrule the criteria for distinguishing between electoral and closed autocracies. This also means that I cannot use these criteria alone to code some observations for which only v2x_polyarchy_dich is missing.

    # But: if one criteria for electoral democracy is not met, and one criteria for electoral autocracy is not met, this must mean that the country is a closed autocracy:
    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 0) | (tb["v2elmulpar_osp_dich"] == 0) | (tb["v2x_polyarchy_dich"] == 0))
        & ((tb["v2elmulpar_osp_hoe"] == 0) | (tb["v2elmulpar_osp_leg_dich"] == 0))
        & (tb[column_new].isna()),
        column_new,
    ] = 0
    # This also means that if one criteria for electoral democracy is not met, yet both criteria for an electoral autocracy is met, it must be an electoral autocracy
    tb.loc[
        ((tb["v2elfrfair_osp_dich"] == 0) | (tb["v2elmulpar_osp_dich"] == 0) | (tb["v2x_polyarchy_dich"] == 0))
        & ((tb["v2elmulpar_osp_hoe"] == 1) & (tb["v2elmulpar_osp_leg_dich"] == 1))
        & (tb[column_new].isna()),
        column_new,
    ] = 1

    # Without regularly scheduled legislative elections on course, there are no multi-party elections for the legislature, which makes a country a closed autocracy (as V-Dem's codebook defines RoW). This holds even where other criteria are missing, and even where V-Dem's released data says otherwise.
    mask_no_leg_elections = tb["v2xlg_elecreg"] == 0
    assert not tb.loc[mask_no_leg_elections, column_new].isin([2, 3]).any(), (
        "Some democracies have no legislative elections on course; decide which criterion should win."
    )
    tb.loc[mask_no_leg_elections, column_new] = 0

    return tb


def compare_with_row_coding(tb: Table) -> Table:
    """Compare our and standard RoW coding."""
    # import pandas as pd
    # filtered_tb = tb[tb['year'] >= 1900]
    # frequency_table = pd.crosstab(index=filtered_tb['regime_row_owid'], columns=filtered_tb['v2x_regime'], dropna=False)

    # 4 Observations are coded differently because v2x_polyarchy in V-Dem's input dataset is barely above 0.5, whereas in the released dataset it is rounded to 0.5 and therefore is not above the coding threshold (conversation with Marcus Tannenberg and Johannes von Römer).
    assert (
        tb.loc[(tb["regime_row_owid"] == 1) & (tb["v2x_regime"] == 2), ["country", "year", "v2x_polyarchy"]].shape[0]
        == 4  # NOTE: went from 4 (2024) to 8 (2025) to 4 (2026)
    )
    tb.loc[(tb["regime_row_owid"] == 1) & (tb["v2x_regime"] == 2), "regime_row_owid"] = 2

    # No observations own classification identifies as electoral democracies, whereas RoW identifies them as liberal democracies
    assert (
        tb.loc[(tb["regime_row_owid"] == 2) & (tb["v2x_regime"] == 3), ["country", "year", "v2x_polyarchy"]].shape[0]
        == 0
    )

    # 49 observations own classification identifies as closed autocracies, whereas RoW does not provide data
    assert (
        tb.loc[
            (tb["regime_row_owid"] == 0) & (tb["v2x_regime"].isna()) & (tb["year"] > 1900),
            ["country", "year", "v2x_polyarchy"],
        ].shape[0]
        == 49  # NOTE: went from 18 (2024) to 17 (2025); 17 -> 49 on coding countries without legislative elections on course as closed autocracies
    )
    # Libya in 1911, 1914, and 1922-1933 can be coded because I use information from v2exhoshog in addition to information from v2ex_hosw to identify head of the executive
    # Albania 1912-1913, Lebanon 1918, Libya 1912-1921, Montenegro 1918, Republic of Vietnam 1901, Slovakia 1939-1944, Tanzania 1914, and Uzbekistan 1901-1911 can be coded because they had no legislative elections on course (v2xlg_elecreg == 0)
    # Honduras in 1934 and 1935, Kazakhstan in 1990, and Turkmenistan in 1990 can be coded because I use information from the other criteria for democracies and autocracies in the absence of information from v2x_polyarchy

    # 12 observations own classification identifies as electoral autocracies, whereas RoW does not provide data
    assert (
        tb.loc[
            (tb["regime_row_owid"] == 1) & (tb["v2x_regime"].isna() & (tb["year"] > 1900)),
            ["country", "year", "v2x_polyarchy"],
        ].shape[0]
        == 12  # NOTE: 13 -> 12 on carrying election scores forward year by year, as the Stata script does (Dominican Republic 1905 can no longer be coded)
    )
    # Observations can be coded because I use information from the other criteria for democracies and autocracies in the absence of information from v2x_polyarchy

    # Observations our classification identifies as closed autocracies, whereas RoW identifies them as electoral autocracies
    assert (
        tb.loc[(tb["regime_row_owid"] == 0) & (tb["v2x_regime"] == 1), ["country", "year"]].shape[0] == 237
    )  # NOTE: went from 141 (2024) to 137 (2025) to 139 (2026); 139 -> 143 on fixing the head-of-government election path; 143 -> 238 on coding countries without legislative elections on course as closed autocracies; 238 -> 237 on treating a missing election type as no election and carrying election scores forward year by year, as the Stata script does

    # Belgium in 1919 is hard-recoded in RoW code, though Marcus Tannenberg does not know why that happens even if the errors in a previous version of the V-Dem dataset should by now be remedied; it only continues to make a difference for Belgium in 1919; I keep the recode.
    # replace regime_row_owid = 1 if country_name == "Belgium" & year == 1919
    tb.loc[(tb["country"] == "Belgium") & (tb["year"] == 1919), "regime_row_owid"] = 1

    # 178 observations with chief executives that were heads of state, which RoW codes higher than we do. Most had multi-party elections for legislature and executive (hence the RoW coding); but their chief executive was neither directly or indirectly chosen through multiparty elections, nor accountable to a legislature chosen through multi-party elections. The rest had no legislative elections on course (v2xlg_elecreg == 0). I therefore do not recode them.
    assert (
        tb.loc[
            (tb["regime_row_owid"] < tb["v2x_regime"])
            & (~tb["v2x_regime"].isna())
            & (tb["v2ex_hosw"] <= 1)
            & (tb["v2ex_hosw"] > 0.5),
            ["country", "year", "v2exnamhos"],
        ].shape[0]
        == 178  # NOTE: went from 111 (2024) to 105 (2025) to 106 (2026); 106 -> 179 on coding countries without legislative elections on course as closed autocracies; 179 -> 178 on following the Stata script's election-score rules
    )
    # Examples include many prominent heads of state which came to office in coup d'etats or rebellions, such as Boumedienne (Algeria 1965), Anez (Bolivia 2019), Buyoya (Burundi 1987), Batista (Cuba 1952), Ankrah (Ghana 1966), Khomeini (Iran 1980), Buhari (Nigeria 1983), Jammeh (The Gambia 1994), and Eyadema (1967 Togo)

    # 34 observations which had multi-party elections for legislature and executive (hence the RoW coding); but which had chief executives which were heads of government that were neither directly or indirectly chosen through multiparty elections, nor were they accountable to a legislature chosen through multi-party elections:
    assert (
        tb.loc[
            (tb["regime_row_owid"] == 0)
            & (tb["v2x_regime"] == 1)
            & (tb["v2elmulpar_osp_exleg"] == 1)
            & (tb["v2ex_hosw"] <= 0.5),
            ["country", "year", "v2elmulpar_osp_exleg", "v2expathhg", "v2ex_legconhog", "v2expathhs", "v2ex_legconhos"],
        ].shape[0]
        == 34  # NOTE: went from 8 to 34 on fixing the head-of-government election path
    )
    # Examples include prominent heads of government which came to office in a rebellion or were appointed by a foreign power, such as Castro (Cuba 1959)

    # NOTE: 3 (2023) -> 21 (2024) observations coded differently because I use v2ex_legconhog above for consistency, while RoW uses v2exaphogp instead. I defer to RoW coding in these cases. It may be that their data pipeline uses date-specific data which are superior to the year-end data used here.
    # NOTE: Then up to 23 in 2025
    # Where there are no legislative elections on course (v2xlg_elecreg == 0), I do not defer and keep our closed autocracy instead (see estimate_row_indicators).
    mask_defer = (
        (tb["regime_row_owid"] == 0)
        & (tb["v2x_regime"] == 1)
        & (tb["v2elmulpar_osp_exleg"] == 0)
        & (tb["v2ex_hosw"] <= 0.5)
    )
    mask_no_leg_elections = tb["v2xlg_elecreg"] == 0
    # NOTE: went from 21 (2024) to 23 (2025) to 24 (2026); 24 -> 2 on fixing the head-of-government election path
    assert (mask_defer & ~mask_no_leg_elections).sum() == 2
    assert (mask_defer & mask_no_leg_elections).sum() == 22
    tb.loc[mask_defer & ~mask_no_leg_elections, "regime_row_owid"] = 1

    # NOTE: 136 -> 270 bservations own classification identifies as electoral autocracies, whereas RoW identifies them as closed autocracies:
    # tb.loc[(tb["regime_row_owid"] == 1) & (tb["v2x_regime"] == 0), ["country", "year"]]

    # NOTE: 130 -> 180 observations with chief executives that were heads of state directly or indirectly elected chief executive and at least moderately multi-party elections for legislative, but which are affected by RoW's different standard filter (2elmulpar_osp_ex instead of v2elmulpar_osp_leg) above:
    # tb.loc[
    #     (tb["regime_row_owid"] == 1) & (tb["v2x_regime"] == 0) & (tb["v2ex_hosw"] <= 1) & (tb["v2ex_hosw"] > 0.5),
    #     ["country", "year", "v2elmulpar_osp_leg_dich", "v2elmulpar_osp_hoe", "v2elmulpar_osp_ex", "v2elmulpar_osp_leg"],
    # ]

    # NOTE: 6 -> 90 observations with chief executives that were heads of government directly or indirectly elected chief executive and at least moderately multi-party elections for legislative, but which are affected by RoW's different standard filter (v2elmulpar_osp instead of v2xlg_elecreg) above:
    # list v2elmulpar_osp_leg v2elmulpar_osp_hoe v2elmulpar_osp v2xlg_elecreg if regime_row_owid == 1 & v2x_regime == 0 & v2ex_hosw <= 0.5
    # NOTE: went from 6 (2024) to 90 (2025)
    assert (
        tb.loc[
            (tb["regime_row_owid"] == 1) & (tb["v2x_regime"] == 0) & (tb["v2ex_hosw"] <= 0.5),
            ["v2elmulpar_osp_leg", "v2elmulpar_osp_hoe", "v2elmulpar_osp", "v2xlg_elecreg"],
        ].shape[0]
        == 10  # NOTE: went from 90 (2024) to 82 (2025) to 81 (2026); 81 -> 16 on fixing the head-of-government election path; 16 -> 10 on following the Stata script's election-score rules
    )

    # No observations which RoW identifies as electoral autocracies, but which own classification identifies as missing:
    # The observations that used to be here had missing values for multi-party legislative elections because there were no legislative elections on course (v2xlg_elecreg == 0). That makes them closed autocracies according to V-Dem's codebook, even though V-Dem's data codes them as electoral autocracies. We follow the codebook (see estimate_row_indicators).
    assert (
        tb.loc[
            (tb["regime_row_owid"].isna()) & (tb["v2x_regime"] == 1),
            [
                "country",
                "year",
                "v2x_elecreg",
                "v2elfrfair_osp_dich",
                "v2elmulpar_osp_dich",
                "v2x_polyarchy_dich",
                "v2elmulpar_osp_hoe",
                "v2elmulpar_osp_leg_dich",
                "v2eltype_0",
                "v2eltype_1",
                "v2eltype_4",
                "v2eltype_5",
            ],
        ].shape[0]
        == 0  # NOTE: went from 34 (2024) to 43 (2025); 43 -> 63 on fixing the head-of-government election path; 63 -> 0 on coding countries without legislative elections on course as closed autocracies
    )

    # No observations which RoW identifies as closed autocracy, but which own classification identifies as missing:
    # The five that used to be here (Democratic Republic of Congo 1993-1996, and Slovakia in 1993, which had not held legislative elections yet) had no legislative elections on course, and are now closed autocracies as well.
    assert (
        tb.loc[
            (tb["regime_row_owid"].isna()) & (tb["v2x_regime"] == 0),
            [
                "country",
                "year",
                "v2elfrfair_osp_dich",
                "v2elmulpar_osp_dich",
                "v2x_polyarchy_dich",
                "v2elmulpar_osp_hoe",
                "v2elmulpar_osp_leg_dich",
            ],
        ].shape[0]
        == 0  # NOTE: 5 -> 0 on coding countries without legislative elections on course as closed autocracies
    )

    # 1 observation which RoW identifies as electoral democracy, but which own classification identifies as missing:
    # We impute Australia in 1900 in later script.
    assert (
        tb.loc[
            (tb["regime_row_owid"].isna()) & (tb["v2x_regime"] == 2),
            [
                "country",
                "year",
                "v2elfrfair_osp_dich",
                "v2elmulpar_osp_dich",
                "v2x_polyarchy_dich",
                "v2x_liberal_dich",
                "v2clacjstm_osp_dich",
                "v2clacjstw_osp_dich",
                "v2cltrnslw_osp_dich",
            ],
        ].shape[0]
        == 1
    )

    return tb


def add_regime_amb_row(tb: Table) -> Table:
    """Finalize expanded and refined Regimes of the World indicator with ambiguous categories."""
    tb["regime_amb_row_owid"] = np.nan

    tb.loc[
        (tb["regime_row_owid"] == 3),
        "regime_amb_row_owid",
    ] = 9
    tb.loc[
        (tb["regime_row_owid"] == 3)
        & (
            (tb["v2elfrfair_osp_low_dich"] == 0)
            | (tb["v2elmulpar_osp_low_dich"] == 0)
            | (tb["v2x_polyarchy_low_dich"] == 0)
            | (tb["v2x_liberal_low_dich"] == 0)
            | (tb["v2clacjstm_osp_low_dich"] == 0)
            | (tb["v2clacjstw_osp_low_dich"] == 0)
            | (tb["v2cltrnslw_osp_low_dich"] == 0)
        ),
        "regime_amb_row_owid",
    ] = 8
    tb.loc[
        (tb["regime_row_owid"] == 2),
        "regime_amb_row_owid",
    ] = 6
    tb.loc[
        (tb["regime_row_owid"] == 2)
        & (
            (tb["v2elfrfair_osp_high_dich"] == 1)
            & (tb["v2elmulpar_osp_high_dich"] == 1)
            & (tb["v2x_polyarchy_high_dich"] == 1)
            & (tb["v2x_liberal_high_dich"] == 1)
            & (tb["v2clacjstm_osp_high_dich"] == 1)
            & (tb["v2clacjstw_osp_high_dich"] == 1)
            & (tb["v2cltrnslw_osp_high_dich"] == 1)
        ),
        "regime_amb_row_owid",
    ] = 7
    # replace regime_amb_row_owid = 5 if regime_row_owid == 2 & (v2elfrfair_osp_low_dich == 0 | v2elmulpar_osp_low_dich == 0 | v2x_polyarchy_low_dich == 0)
    tb.loc[
        (tb["regime_row_owid"] == 2)
        & (
            (tb["v2elfrfair_osp_low_dich"] == 0)
            | (tb["v2elmulpar_osp_low_dich"] == 0)
            | (tb["v2x_polyarchy_low_dich"] == 0)
        ),
        "regime_amb_row_owid",
    ] = 5
    tb.loc[
        (tb["regime_row_owid"] == 1),
        "regime_amb_row_owid",
    ] = 3
    tb.loc[
        (tb["regime_row_owid"] == 1)
        & (
            (tb["v2elfrfair_osp_high_dich"] == 1)
            & (tb["v2elmulpar_osp_high_dich"] == 1)
            & (tb["v2x_polyarchy_high_dich"] == 1)
        ),
        "regime_amb_row_owid",
    ] = 4
    tb.loc[
        (tb["regime_row_owid"] == 1) & ((tb["v2elmulpar_osp_hoe_low"] == 0) | (tb["v2elmulpar_osp_leg_low_dich"] == 0)),
        "regime_amb_row_owid",
    ] = 2
    tb.loc[
        (tb["regime_row_owid"] == 0),
        "regime_amb_row_owid",
    ] = 0
    tb.loc[
        (tb["regime_row_owid"] == 0) & (tb["v2elmulpar_osp_hoe_high"] == 1) & (tb["v2elmulpar_osp_leg_high_dich"] == 1),
        "regime_amb_row_owid",
    ] = 1

    # import pandas as pd
    # filtered_tb = tb[tb['year'] >= 1900]
    # filtered_tb = tb[(tb['year'] >= 1900) * (tb["regime_row_owid"] == tb["v2x_regime"])]
    # frequency_table = pd.crosstab(index=filtered_tb['regime_amb_row_owid'], columns=filtered_tb['v2x_regime_amb'], dropna=False)
    return tb


def drop_columns(tb: Table) -> Table:
    """Drop columns that are not of interest."""
    tb = tb.drop(
        columns=[
            "v2x_regime",
            "v2x_regime_amb",
            "v2x_elecreg",
            "v2xex_elecreg",
            "v2xlg_elecreg",
            "v2eltype_0",
            "v2eltype_1",
            "v2eltype_2",
            "v2eltype_3",
            "v2eltype_4",
            "v2eltype_5",
            "v2eltype_6",
            "v2eltype_7",
            "v2eltype_8",
            "v2eltype_9",
            "v2elmulpar_osp",
            "v2elfrfair_osp",
            "v2elmulpar_osp",
            "v2elmulpar_osp_leg",
            "v2elfrfair_osp",
            "v2exnamhos",
            "v2expathhs",
            "v2exnamhog",
            "v2exaphogp",
            "v2expathhg",
            "v2ex_legconhog",
            "v2ex_legconhos",
            "v2elmulpar_osp_ex",
            "v2elmulpar_osp_ex",
            "v2elmulpar_osp_leg",
            # NOTE: v2elmulpar_osp_hos and v2elmulpar_osp_hog used to be dropped here, but the
            # "ever had a woman leader" indicators need them. They are dropped in
            # estimate_ever_female_indicators instead, once those are built.
            "v2elmulpar_osp_exleg",
            "v2cltrnslw_osp",
            "v2clacjstm_osp",
            "v2clacjstw_osp",
            "v2elmulpar_osp_codehigh",
            "v2elmulpar_osp_codelow",
            "v2elfrfair_osp_codehigh",
            "v2elfrfair_osp_codelow",
            "v2elmulpar_osp_high",
            "v2elmulpar_osp_low",
            "v2elfrfair_osp_high",
            "v2elfrfair_osp_low",
            "v2elmulpar_osp_ex_high",
            "v2elmulpar_osp_ex_high",
            "v2elmulpar_osp_ex_low",
            "v2elmulpar_osp_ex_low",
            "v2elmulpar_osp_leg_high",
            "v2elmulpar_osp_leg_high",
            "v2elmulpar_osp_leg_low",
            "v2elmulpar_osp_leg_low",
            "v2elmulpar_osp_hos_high",
            "v2elmulpar_osp_hos_low",
            "v2elmulpar_osp_hog_high",
            "v2elmulpar_osp_hog_low",
            "v2elmulpar_osp_exleg_high",
            "v2elmulpar_osp_exleg_low",
            "v2cltrnslw_osp_codehigh",
            "v2cltrnslw_osp_codelow",
            "v2clacjstm_osp_codehigh",
            "v2clacjstm_osp_codelow",
            "v2clacjstw_osp_codehigh",
            "v2clacjstw_osp_codelow",
        ]
    )
    return tb


def rename_columns(tb: Table) -> Table:
    """Rename variables of interest."""
    tb = tb.rename(
        columns={
            "v2x_polyarchy_dich": "electdem_dich_row_owid",  # _owid suffix to reflect that I coded the variable slightly differently than Lührmann et al.
            "v2x_polyarchy_high_dich": "electdem_dich_high_row_owid",
            "v2x_polyarchy_low_dich": "electdem_dich_low_row_owid",
            "v2elfrfair_osp_dich": "electfreefair_row",
            "v2elfrfair_osp_high_dich": "electfreefair_high_row",
            "v2elfrfair_osp_low_dich": "electfreefair_low_row",
            "v2elmulpar_osp_dich": "electmulpar_row",
            "v2elmulpar_osp_high_dich": "electmulpar_high_row",
            "v2elmulpar_osp_low_dich": "electmulpar_low_row",
            "v2x_liberal_dich": "lib_dich_row",
            "v2x_liberal_high_dich": "lib_dich_high_row",
            "v2x_liberal_low_dich": "lib_dich_low_row",
            "v2clacjstm_osp_dich": "accessjust_m_row",
            "v2clacjstm_osp_high_dich": "accessjust_m_high_row",
            "v2clacjstm_osp_low_dich": "accessjust_m_low_row",
            "v2clacjstw_osp_dich": "accessjust_w_row",
            "v2clacjstw_osp_high_dich": "accessjust_w_high_row",
            "v2clacjstw_osp_low_dich": "accessjust_w_low_row",
            "v2cltrnslw_osp_dich": "transplaws_row",
            "v2cltrnslw_osp_high_dich": "transplaws_high_row",
            "v2cltrnslw_osp_low_dich": "transplaws_low_row",
            "v2elmulpar_osp_hoe": "electmulpar_hoe_row_owid",  # _owid suffix to reflect that I coded the variable slightly differently than Lührmann et al.
            "v2elmulpar_osp_hoe_high": "electmulpar_hoe_high_row_owid",
            "v2elmulpar_osp_hoe_low": "electmulpar_hoe_low_row_owid",
            "v2elmulpar_osp_leg_dich": "electmulpar_leg_row",
            "v2elmulpar_osp_leg_high_dich": "electmulpar_leg_high_row",
            "v2elmulpar_osp_leg_low_dich": "electmulpar_leg_low_row",
            "v2x_polyarchy": "electdem_vdem",
            "v2x_polyarchy_codelow": "electdem_vdem_low",
            "v2x_polyarchy_codehigh": "electdem_vdem_high",
            "v2x_elecoff": "electoff_vdem",
            "v2xel_frefair": "electfreefair_vdem",
            "v2xel_frefair_codelow": "electfreefair_vdem_low",
            "v2xel_frefair_codehigh": "electfreefair_vdem_high",
            "v2x_frassoc_thick": "freeassoc_vdem",
            "v2x_frassoc_thick_codelow": "freeassoc_vdem_low",
            "v2x_frassoc_thick_codehigh": "freeassoc_vdem_high",
            "v2x_suffr": "suffr_vdem",
            "v2x_freexp_altinf": "freeexpr_vdem",
            "v2x_freexp_altinf_codelow": "freeexpr_vdem_low",
            "v2x_freexp_altinf_codehigh": "freeexpr_vdem_high",
            "v2x_libdem": "libdem_vdem",
            "v2x_libdem_codelow": "libdem_vdem_low",
            "v2x_libdem_codehigh": "libdem_vdem_high",
            "v2x_liberal": "lib_vdem",
            "v2x_liberal_codelow": "lib_vdem_low",
            "v2x_liberal_codehigh": "lib_vdem_high",
            "v2xcl_rol": "indiv_libs_vdem",
            "v2xcl_rol_codelow": "indiv_libs_vdem_low",
            "v2xcl_rol_codehigh": "indiv_libs_vdem_high",
            "v2x_jucon": "judicial_constr_vdem",
            "v2x_jucon_codelow": "judicial_constr_vdem_low",
            "v2x_jucon_codehigh": "judicial_constr_vdem_high",
            "v2xlg_legcon": "legis_constr_vdem",
            "v2xlg_legcon_codelow": "legis_constr_vdem_low",
            "v2xlg_legcon_codehigh": "legis_constr_vdem_high",
            "v2x_partipdem": "participdem_vdem",
            "v2x_partipdem_codelow": "participdem_vdem_low",
            "v2x_partipdem_codehigh": "participdem_vdem_high",
            "v2x_partip": "particip_vdem",
            "v2x_partip_codelow": "particip_vdem_low",
            "v2x_partip_codehigh": "particip_vdem_high",
            "v2x_cspart": "civsoc_particip_vdem",
            "v2x_cspart_codelow": "civsoc_particip_vdem_low",
            "v2x_cspart_codehigh": "civsoc_particip_vdem_high",
            "v2xdd_dd": "dirpop_vote_vdem",
            "v2xel_locelec": "locelect_vdem",
            "v2xel_locelec_codelow": "locelect_vdem_low",
            "v2xel_locelec_codehigh": "locelect_vdem_high",
            "v2xel_regelec": "regelect_vdem",
            "v2xel_regelec_codelow": "regelect_vdem_low",
            "v2xel_regelec_codehigh": "regelect_vdem_high",
            "v2x_delibdem": "delibdem_vdem",
            "v2x_delibdem_codelow": "delibdem_vdem_low",
            "v2x_delibdem_codehigh": "delibdem_vdem_high",
            "v2xdl_delib": "delib_vdem",
            "v2xdl_delib_codelow": "delib_vdem_low",
            "v2xdl_delib_codehigh": "delib_vdem_high",
            "v2dlreason": "justified_polch_vdem",
            "v2dlreason_codelow": "justified_polch_vdem_low",
            "v2dlreason_codehigh": "justified_polch_vdem_high",
            "v2dlcommon": "justcomgd_polch_vdem",
            "v2dlcommon_codelow": "justcomgd_polch_vdem_low",
            "v2dlcommon_codehigh": "justcomgd_polch_vdem_high",
            "v2dlcountr": "counterarg_polch_vdem",
            "v2dlcountr_codelow": "counterarg_polch_vdem_low",
            "v2dlcountr_codehigh": "counterarg_polch_vdem_high",
            "v2dlconslt": "elitecons_polch_vdem",
            "v2dlconslt_codelow": "elitecons_polch_vdem_low",
            "v2dlconslt_codehigh": "elitecons_polch_vdem_high",
            "v2dlengage": "soccons_polch_vdem",
            "v2dlengage_codelow": "soccons_polch_vdem_low",
            "v2dlengage_codehigh": "soccons_polch_vdem_high",
            "v2x_egaldem": "egaldem_vdem",
            "v2x_egaldem_codelow": "egaldem_vdem_low",
            "v2x_egaldem_codehigh": "egaldem_vdem_high",
            "v2x_egal": "egal_vdem",
            "v2x_egal_codelow": "egal_vdem_low",
            "v2x_egal_codehigh": "egal_vdem_high",
            "v2xeg_eqprotec": "equal_rights_vdem",
            "v2xeg_eqprotec_codelow": "equal_rights_vdem_low",
            "v2xeg_eqprotec_codehigh": "equal_rights_vdem_high",
            "v2xeg_eqaccess": "equal_access_vdem",
            "v2xeg_eqaccess_codelow": "equal_access_vdem_low",
            "v2xeg_eqaccess_codehigh": "equal_access_vdem_high",
            "v2xeg_eqdr": "equal_res_vdem",
            "v2xeg_eqdr_codelow": "equal_res_vdem_low",
            "v2xeg_eqdr_codehigh": "equal_res_vdem_high",
            "v2x_civlib": "civ_libs_vdem",
            "v2x_civlib_codelow": "civ_libs_vdem_low",
            "v2x_civlib_codehigh": "civ_libs_vdem_high",
            "v2x_clphy": "phys_integr_libs_vdem",
            "v2x_clphy_codehigh": "phys_integr_libs_vdem_high",
            "v2x_clphy_codelow": "phys_integr_libs_vdem_low",
            "v2x_clpol": "pol_libs_vdem",
            "v2x_clpol_codehigh": "pol_libs_vdem_high",
            "v2x_clpol_codelow": "pol_libs_vdem_low",
            "v2x_clpriv": "priv_libs_vdem",
            "v2x_clpriv_codehigh": "priv_libs_vdem_high",
            "v2x_clpriv_codelow": "priv_libs_vdem_low",
            "v2x_gender": "wom_emp_vdem",
            "v2x_gender_codehigh": "wom_emp_vdem_high",
            "v2x_gender_codelow": "wom_emp_vdem_low",
            "v2x_gencl": "wom_civ_libs_vdem",
            "v2x_gencl_codehigh": "wom_civ_libs_vdem_high",
            "v2x_gencl_codelow": "wom_civ_libs_vdem_low",
            "v2x_gencs": "wom_civ_soc_vdem",
            "v2x_gencs_codehigh": "wom_civ_soc_vdem_high",
            "v2x_gencs_codelow": "wom_civ_soc_vdem_low",
            "v2x_genpp": "wom_pol_par_vdem",
            "v2x_genpp_codehigh": "wom_pol_par_vdem_high",
            "v2x_genpp_codelow": "wom_pol_par_vdem_low",
            "v2lgfemleg": "wom_parl_vdem",
            "v2exfemhos_31d": "wom_hos_vdem",
            "v2exfemhog_31d": "wom_hog_vdem",
            "v2clsocgrp": "socgr_civ_libs_vdem",
            "v2clsocgrp_codehigh": "socgr_civ_libs_vdem_high",
            "v2clsocgrp_codelow": "socgr_civ_libs_vdem_low",
            "v2pepwrsoc": "socgr_pow_vdem",
            "v2pepwrsoc_codehigh": "socgr_pow_vdem_high",
            "v2pepwrsoc_codelow": "socgr_pow_vdem_low",
            "v2svstterr": "terr_contr_vdem",
            "v2svstterr_codehigh": "terr_contr_vdem_high",
            "v2svstterr_codelow": "terr_contr_vdem_low",
            "v2x_rule": "rule_of_law_vdem",
            "v2x_rule_codehigh": "rule_of_law_vdem_high",
            "v2x_rule_codelow": "rule_of_law_vdem_low",
            "v2clrspct": "public_admin_vdem",
            "v2clrspct_codehigh": "public_admin_vdem_high",
            "v2clrspct_codelow": "public_admin_vdem_low",
            "v2svinlaut": "int_auton_vdem",
            "v2svinlaut_codehigh": "int_auton_vdem_high",
            "v2svinlaut_codelow": "int_auton_vdem_low",
            "v2svdomaut": "dom_auton_vdem",
            "v2svdomaut_codehigh": "dom_auton_vdem_high",
            "v2svdomaut_codelow": "dom_auton_vdem_low",
            "v2x_corr": "corruption_vdem",
            "v2x_corr_codehigh": "corruption_vdem_high",
            "v2x_corr_codelow": "corruption_vdem_low",
            "v2x_pubcorr": "corr_publsec_vdem",
            "v2x_pubcorr_codehigh": "corr_publsec_vdem_high",
            "v2x_pubcorr_codelow": "corr_publsec_vdem_low",
            "v2x_execorr": "corr_exec_vdem",
            "v2x_execorr_codehigh": "corr_exec_vdem_high",
            "v2x_execorr_codelow": "corr_exec_vdem_low",
            "v2lgcrrpt": "corr_leg_vdem",
            "v2lgcrrpt_codehigh": "corr_leg_vdem_high",
            "v2lgcrrpt_codelow": "corr_leg_vdem_low",
            "v2jucorrdc": "corr_jud_vdem",
            "v2jucorrdc_codehigh": "corr_jud_vdem_high",
            "v2jucorrdc_codelow": "corr_jud_vdem_low",
            "e_ti_cpi": "corruption_cpi",
            "v2xnp_pres": "personalism_vdem",
            "v2xnp_pres_codehigh": "personalism_vdem_high",
            "v2xnp_pres_codelow": "personalism_vdem_low",
            "v2xcs_ccsi": "civ_soc_str_vdem",
            "v2xcs_ccsi_codehigh": "civ_soc_str_vdem_high",
            "v2xcs_ccsi_codelow": "civ_soc_str_vdem_low",
            "v2eltrnout": "turnout_vdem",
            "v2elvaptrn": "turnout_total_vdem",
            "e_wbgi_gee": "goveffective_vdem_wbgi",
        }
    )
    tb.columns = tb.columns.str.replace(r"code(low|high)", r"\1", regex=True)
    return tb


def standardise_country_names(tb: Table) -> Table:
    """Standardise country names.

    TODO: This should be done by standard function!
    """
    # Replace values in 'country_name' column based on conditions
    tb["country"] = tb["country"].replace(
        {
            "Burma/Myanmar": "Myanmar",
            "Democratic Republic of the Congo": "Democratic Republic of Congo",
            "Ivory Coast": "Cote d'Ivoire",
            "Republic of the Congo": "Congo",
            "The Gambia": "Gambia",
            "Palestine/British Mandate": "Palestine",
            "Timor-Leste": "East Timor",
            "United States of America": "United States",
            "Würtemberg": "Kingdom of Wurttemberg",
            "Czech Republic": "Czechia",
            "German Democratic Republic": "East Germany",
            "Hesse-Kassel": "Hesse Electoral",
            "Hesse-Darmstadt": "Hesse Grand Ducal",
            "South Yemen": "Yemen People's Republic",
            # Nassau?
        }
    )
    return tb


def estimate_gender_hoe_indicator(tb: Table) -> Table:
    """Create variable identifying gender of chief executive."""

    def _estimate_indicator(tb, column_name, hos_col, hog_col):
        tb[column_name] = np.nan
        # If head of state is more powerful than head of government, and head of state is the head of the executive, then update `column_name` accordingly
        tb.loc[(tb["v2ex_hosw"] <= 1) & (tb["v2ex_hosw"] > 0.5) & (tb[hos_col].notna()), column_name] = tb[hos_col]
        # Update `column_name` based on the power of head of state relative to head of government
        tb.loc[(tb["v2ex_hosw"] <= 0.5) & (tb[hog_col].notna()), column_name] = tb[hog_col]
        # If head of state is also head of government, they are the head of the executive.
        tb.loc[(tb["v2exhoshog"] == 1) & (tb[hos_col].notna()), column_name] = tb[hos_col]
        # If head of government is less powerful than head of state, head of state must be more powerful than head of government.
        tb.loc[(tb["v2ex_hogw"] == 0) & (tb[hos_col].notna()), column_name] = tb[hos_col]

        return tb

    # 1/ Gender of HOE by 31st December (then use corrected versions of gender flags)
    tb = _estimate_indicator(tb, "wom_hoe_vdem", "wom_hos_vdem", "wom_hog_vdem")

    # 2/ Was HOE female anytime of the year? (then use the original gender flags by V-Dem)
    tb = _estimate_indicator(tb, "femhoe_owid", "v2exfemhos", "v2exfemhog")

    # Drop columns
    tb = tb.drop(
        columns=[
            "v2ex_hosw",
            "v2ex_hogw",
        ]
    )
    return tb


def estimate_gender_leaders_anytime(tb: Table) -> Table:
    """Gender of each leader at any point during the year, with unclear cases read as a man.

    The `wom_*_vdem` indicators refer to whoever held the office on December 31. These working
    columns are their counterparts referring to any point during the year, so that a woman who held
    the office for only part of a year still counts.

    Two adjustments are needed. First, V-Dem only fills the head-of-government columns when the head
    of government is a different person from the head of state; when they are the same person
    (`v2exhoshog` = 1) it codes that person under the head-of-state columns only. So the
    head-of-state gender is carried over, exactly as it already is for the December 31 flags.

    Second, whatever gender is still unrecorded is read as a man, which keeps the cumulative
    indicators decisive and can only understate how many countries had a woman leader. Most such
    years name the officeholder but leave the gender field empty — 70 people in all, every one of
    them a man; the rest are collective bodies or successions of short-lived officeholders that
    V-Dem could not code. This is applied to these working columns alone, so the published
    year-by-year gender indicators still report an unrecorded gender as missing.
    """
    for office, columns in OFFICES.items():
        tb[_column_anytime(office)] = tb[columns["gender"]].astype("float64")

    # Carry the head-of-state gender over to the head of government where one person holds both.
    mask = (tb[_column_anytime("hos")].notna()) & (tb["v2exhoshog"] == 1)
    tb.loc[mask, _column_anytime("hog")] = tb.loc[mask, _column_anytime("hos")]

    # V-Dem's own head-of-state and head-of-government flags never contradict each other when the
    # two offices are held by the same person, so the carry-over cannot overwrite anything.
    both = (tb["v2exhoshog"] == 1) & tb["v2exfemhos"].notna() & tb["v2exfemhog"].notna()
    assert (tb.loc[both, "v2exfemhos"] == tb.loc[both, "v2exfemhog"]).all(), (
        "V-Dem reports different genders for the head of state and head of government while the two are the same person."
    )

    # Without that carry-over most head-of-government years would be missing, and the fill below
    # would silently turn them all into men.
    missing = tb[_column_anytime("hog")].isna().mean()
    assert missing < 0.1, f"Gender of the head of government is still missing for {missing:.0%} of observations."

    for office in OFFICES:
        tb[_column_anytime(office)] = tb[_column_anytime(office)].fillna(0)

    return tb


def _flag_ever_female(tb: Table, column_src: str, column_out: str) -> Table:
    """Turn a yearly 0/1 flag into "a woman had held the office by this year", per country.

    The input carries no missing values, since every unclear case is read conservatively upstream,
    so a plain running maximum settles each country-year as either yes or no.
    """
    assert not tb[column_src].isna().any(), f"`{column_src}` has missing values, which would spread."
    tb[column_out] = tb.groupby("country", observed=True)[column_src].cummax().astype("Int64")
    return tb


def estimate_ever_female_indicators(tb: Table) -> Table:
    """Estimate whether a country ever had a woman leader, for each of the three offices.

    Two indicators per office:

    - `wom_<office>_ever`: a woman held the office in that year or any earlier one.
    - `wom_<office>_ever_dem`: same, but only counting years where the office was filled through
      multi-party elections *and* the country was an electoral or liberal democracy. Both conditions
      are needed. Requiring only democracy would count hereditary monarchs — Elizabeth II in the
      United Kingdom, Margrethe II in Denmark — as democratically elected women heads of state.
      Requiring only multi-party elections would count Isabella II of Spain, who reigned by
      inheritance alongside an elected legislature.

    Every unclear case is read conservatively, so each country-year comes out as either yes or no,
    and the indicators can only understate how many countries had a woman leader.
    """
    # An unrecorded regime counts as non-democratic, so test for democracy rather than against it.
    is_democracy = tb["regime_row_owid"].isin([2, 3])

    columns = []
    for office, office_columns in OFFICES.items():
        column_woman = _column_anytime(office)
        column_ever = f"wom_{office}_ever"
        column_ever_dem = f"{column_ever}_dem"

        tb = _flag_ever_female(tb, column_woman, column_ever)

        # Likewise, an unrecorded way of filling the office counts as not elected.
        was_elected = tb[office_columns["elected"]] == 1
        tb[column_ever_dem] = ((tb[column_woman] == 1) & was_elected & is_democracy).astype("float64")
        tb = _flag_ever_female(tb, column_ever_dem, column_ever_dem)

        columns += [column_ever, column_ever_dem]

    # Only report for countries that V-Dem still lists in the last year of the data, since the
    # question is about the history of countries that exist today.
    countries_last = tb.loc[tb["year"] == tb["year"].max(), "country"].unique()
    tb.loc[~tb["country"].isin(countries_last), columns] = np.nan

    sanity_check_ever_female(tb, columns)

    # These only existed to build the indicators above.
    tb = tb.drop(columns=[_column_anytime(office) for office in OFFICES] + ["v2elmulpar_osp_hos", "v2elmulpar_osp_hog"])

    return tb


def sanity_check_ever_female(tb: Table, columns: list[str]) -> None:
    """Check the "ever had a woman leader" indicators."""
    countries_last = tb.loc[tb["year"] == tb["year"].max(), "country"].unique()
    is_current = tb["country"].isin(countries_last)

    for column in columns:
        assert set(tb[column].dropna().unique()) <= {0, 1}, f"`{column}` has values other than 0 and 1."

        # Reading every unclear case conservatively leaves no country-year undecided, so the only
        # empty values belong to countries V-Dem no longer lists.
        assert not tb.loc[is_current, column].isna().any(), f"`{column}` leaves country-years undecided."
        assert tb.loc[~is_current, column].isna().all(), (
            f"`{column}` reports countries that V-Dem does not list in the last year of the data."
        )

        # Once a woman has held the office, every later year must stay flagged.
        flagged = tb[column].fillna(0).groupby(tb["country"], observed=True).cummax()
        assert (tb.loc[flagged == 1, column] == 1).all(), f"`{column}` stops being 1 after a woman held the office."

        # A woman cannot have been democratically elected to an office she never held.
        if column.endswith("_ever_dem"):
            column_plain = column.removesuffix("_dem")
            assert not ((tb[column] == 1) & (tb[column_plain] == 0)).any(), (
                f"`{column}` is 1 where `{column_plain}` is 0, which is impossible."
            )


# %%
