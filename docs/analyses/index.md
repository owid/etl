# Technical publications

On this page, we publish technical reports on data projects at Our World in Data. These reports include methodology, replication code, and supplementary data or figures. They often support live articles on our site. You can think of them as the "technical appendices" to our research articles.

This is just a sneak peek into some of our data work. But note that all our code is public, and you can explore our full data processing pipelines in [the ETL repository](https://github.com/owid/etl).


!!! note ""

    ## [Does the news reflect what we die from?](media_deaths/methodology.md)

    This analysis accompanies the article "[Does the news reflect what we die from?](https://ourworldindata.org/does-the-news-reflect-what-we-die-from)". It compares the leading causes of death in the United States in 2023 with the amount of media coverage each receives.

    [:material-book-open-variant: Methodology](media_deaths/methodology.md){ .md-button }
    [:material-notebook: Notebook](media_deaths/media_deaths_analysis.html){ .md-button }
    [:material-play-circle: Run in Colab](https://colab.research.google.com/github/owid/etl/blob/master/docs/analyses/media_deaths/media_deaths_analysis.ipynb){ .md-button }
    [:material-download: Download data (ZIP)](https://catalog.owid.io/analyses/media-deaths-analysis-data.zip){ .md-button }


!!! note ""

    ## [Land use for biofuels vs. solar](biofuels_land_use/index.md)
    This document is a technical companion to the article ["Putting solar panels on land used for biofuels would produce enough electricity for all cars and trucks to go electric"](https://ourworldindata.org/biofuel-land-solar-electric-vehicles), that examines how much land is currently used to grow crops for biofuels, and the opportunity cost of that land compared with using it for solar photovoltaic.

    [:material-book-open-variant: Methodology](biofuels_land_use/index.md){ .md-button }

!!! note ""

    ## [Food supply of world regions](food_supply_of_world_regions/food_supply_of_world_regions.html)
    Analysis of food supply and agricultural land data of world regions.

    [:material-notebook: View notebook](food_supply_of_world_regions/food_supply_of_world_regions.html){ .md-button }
    [:material-play-circle: Run in Colab](https://colab.research.google.com/github/owid/etl/blob/master/docs/analyses/food_supply_of_world_regions/food_supply_of_world_regions.ipynb){ .md-button }
    [:material-download: Download notebook](https://raw.githubusercontent.com/owid/etl/master/docs/analyses/food_supply_of_world_regions/food_supply_of_world_regions.ipynb){ .md-button }


!!! note ""

    ## [COVID-19 work](../api/covid.md)
    Summary of our data work during COVID-19 pandemic, with all the relevant links to data and research. For a less technical, but more narrative summary, refer to our [COVID-19 history article](https://ourworldindata.org/owid-covid-history).

    [:material-book-open-variant: Methodology](../api/covid.md){ .md-button }
    [:material-download: Download data (CSV)](https://catalog.ourworldindata.org/garden/covid/latest/compact/compact.csv){ .md-button }

!!! note ""

    ## [Population projection tool: How will populations across the world change in the 21st century?](population_tool/index.md)
    This document is a technical companion to the article ["Population tool: How will populations across the world change in the 21st century?"](https://ourworldindata.org/population-tool), explaining the cohort-component model used to project population totals and age structure based on fertility rates, life expectancy, and net migration.

    [:material-book-open-variant: Methodology](population_tool/index.md){ .md-button }

!!! note ""

    ## [Tracking historical progress against slavery and forced labor: a long-run data view](slavery_historical_data/index.md)
    This document is a technical companion to the article ["Tracking historical progress against slavery and forced labor: a long-run data view"](https://ourworldindata.org/slavery).

    [:material-book-open-variant: Methodology](slavery_historical_data/index.md){ .md-button }

!!! note ""

    ## [Global food trade data](food_trade/food_trade.html)
    Technical companion to the article ["How does food get traded around the world?"](https://ourworldindata.org/how-does-food-get-traded-around-the-world).
    It examines FAOSTAT's *Detailed Trade Matrix*, including how complete the bilateral coverage is, and how well the exporting and importing countries' reports agree. It also explains the methodological choices behind our food trade visualization, including how we combine data from different FAOSTAT datasets and how we merge the separate codes that split a single commodity.


    [:material-notebook: View notebook](food_trade/food_trade.html){ .md-button }
    [:material-play-circle: Run in Colab](https://colab.research.google.com/github/owid/etl/blob/master/docs/analyses/food_trade/food_trade.ipynb){ .md-button }
    [:material-download: Download notebook](https://raw.githubusercontent.com/owid/etl/master/docs/analyses/food_trade/food_trade.ipynb){ .md-button }

!!! note ""

    ## [How many chickens are killed in egg production?](chickens_killed_in_egg_production/chickens_killed_in_egg_production.html)
    Technical companion to the article ["Egg production kills more animals than beef, pork, and lamb combined"](https://ourworldindata.org/egg-production-kills-more-animals-than-beef-pork-and-lamb-combined).
    It explains how we estimate the number of chickens killed in egg production from FAOSTAT's data on laying hens, and the main limitations of that estimate.
    It also compares the estimate with figures from other sources for individual countries, particularly China, the world's largest egg producer.

    [:material-notebook: View notebook](chickens_killed_in_egg_production/chickens_killed_in_egg_production.html){ .md-button }
    [:material-play-circle: Run in Colab](https://colab.research.google.com/github/owid/etl/blob/master/docs/analyses/chickens_killed_in_egg_production/chickens_killed_in_egg_production.ipynb){ .md-button }
    [:material-download: Download notebook](https://raw.githubusercontent.com/owid/etl/master/docs/analyses/chickens_killed_in_egg_production/chickens_killed_in_egg_production.ipynb){ .md-button }

<!-- TODO: The link to the article is a placeholder. Update it once the article is published. -->

!!! note ""

    ## [Food balances in calories and protein, from crops to food](food_supply_chain/food_supply_chain.html)
    Technical companion to the article ["The world produces enough calories to feed a global population twice the size. Where do they go?"](https://ourworldindata.org/the-world-produces-enough-calories-to-feed-a-global-population-twice-the-size-where-do-they-go).
    It explains how we convert FAOSTAT's food balances from tonnes into calories and protein, to follow each country's food from the crops harvested to the food available to eat.

    [:material-notebook: View notebook](food_supply_chain/food_supply_chain.html){ .md-button }
    [:material-play-circle: Run in Colab](https://colab.research.google.com/github/owid/etl/blob/master/docs/analyses/food_supply_chain/food_supply_chain.ipynb){ .md-button }
    [:material-download: Download notebook](https://raw.githubusercontent.com/owid/etl/master/docs/analyses/food_supply_chain/food_supply_chain.ipynb){ .md-button }
