<a className="gh-badge" href="https://datahub.io/core/london-life-expectancy"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

On 2021–23 death rates, a boy born in Richmond upon Thames would live to 82, five years longer than one born in Barking and Dagenham. Life expectancy for men and women, at birth and at 65, in London's 32 boroughs, from the Office for National Statistics; figures at birth go back to 1991–93.

## Data

- `data/life-expectancy-by-borough.csv`: men and women, at birth and at 65, in each three-year period from 2001–03 to 2021–23, with the range of uncertainty. It covers 32 boroughs, the English regions, England, Scotland and Wales. **Use this file from 2001–03 on.**
- `data/male-life-expectancy.csv` and `data/female-life-expectancy.csv`: the older series, at birth, from 1991–93 to 2016–18. The year column gives the last of the three years.
- `data/life-expectancy-at-65.csv`: the older series at 65, **men only**, from 2000–02 to 2016–18.

The older files are kept as they were published in March 2021. The ONS has since revised the figures for years after 2011, some by a lot: men in Westminster in 2016–18 went from 83.9 years to 81.5. Do not join the old and new files at a recent year.

Three years are combined because yearly figures for one borough jump about. The City of London is left out: it has too few residents. These figures describe death rates in the period, not a forecast for a child born today.

## Where the figures come from

- [Office for National Statistics, life expectancy for local areas of Great Britain](https://www.ons.gov.uk/peoplepopulationandcommunity/healthandsocialcare/healthandlifeexpectancies/datasets/lifeexpectancyforlocalareasofgreatbritain), released on 4 December 2024.
- [London Datastore, life expectancy at birth and at age 65 by borough](https://data.london.gov.uk/download/life-expectancy-birth-and-age-65-borough/b37eea33-4f3b-4c54-8590-4b68ba241165/life-expectancy-birth-over65-borough.xls) (Excel file), for the older files.

The newer file was last fetched on 26 December 2026. It is not on a timer: `python scripts/london-life-expectancy.py` (no extra packages needed) fetches the latest ONS edition.

### License

Open Government Licence

> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions.
Using Information under this licence
>Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below.
> The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below.
> This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
