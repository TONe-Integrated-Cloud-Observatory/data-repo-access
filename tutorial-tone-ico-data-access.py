# /// script
# dependencies = [
#     "marimo>=0.26.1",
# ]
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Tutorial for TONe ICO data access
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Create a dask cluster (for efficient computations)
    """)


@app.cell
def _():
    from dask.distributed import Client
    client = Client(processes=False)
    client
    return (client,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Necessary Python imports
    """)


@app.cell
def _():
    import marimo as mo
    import icechunk
    import pandas as pd
    import xarray as xr
    import hvplot.xarray
    import holoviews as hv

    hv.extension("bokeh")
    return icechunk, mo, xr


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Define a function for reading TONe ICO datasets
    """)


@app.cell
def _(icechunk, xr):
    def read_level0_data_repo(repo_L0_bucket):

        repo_prefix = ''
        repo_endpoint_url = 'https://tone-ico-gws-o.s3-ext.jc.rl.ac.uk/'
        repo_region = 'auto'
        repo_anonymous = True

        storage = icechunk.s3_storage(
            bucket=repo_L0_bucket,
            prefix=repo_prefix,
            endpoint_url=repo_endpoint_url,
            region=repo_region,
            anonymous=repo_anonymous,
            # ....Put the bucket name in the URL path. Without this, bucket names without dots
            #     (e.g. 'radiosonde-level0-repo') are sent to a sub-domain of the endpoint, where
            #     JASMIN presents a self-signed certificate ("invalid peer certificate: UnknownIssuer").
            force_path_style=True,
        )
        repo = icechunk.Repository.open(storage)
        session = repo.readonly_session(branch='main')
        if repo_L0_bucket.endswith('-level0-repo'):
            # ....New repos (e.g. 'radiosonde-level0-repo'): every instrument is stored as an
            #     xarray DataTree, with groups such as 'measurements' or 'sounding' and 'sources'
            dt = xr.open_datatree(session.store, engine='zarr', consolidated=False, chunks={})
            return dt
        elif 'radiosonde' in repo_L0_bucket:
            # ....Radiosonde data are stored as an xarray DataTree
            dt = xr.open_datatree(session.store, engine='zarr', consolidated=True)
            return dt    
        else:
            # ....All other TONe-ICO data are stored as xarray DataSets
            ds = xr.open_zarr(session.store, consolidated=False)
            return ds


    return (read_level0_data_repo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Names of TONe ICO data repositories
    """)


@app.cell
def _():
    repo = {
        'aws_troll':    'automatic-weather-station-troll-station.level0.repo',
        'aws_airfield': 'automatic-weather-station-troll-airfield.level0.repo',
        'radar':        'doppler-scanning-cloud-radar-level0-repo',
        'lidar':        'depolarisation-lidar-ceilometer-level0-repo',
        'sonde':        'radiosonde-level0-repo',
        'mwr':          'scanning-microwave-radiometer-level0-repo',
    }
    return (repo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Read and plot CL61 lidar data
    """)


@app.cell
def _(read_level0_data_repo, repo):
    lidar = read_level0_data_repo(repo['lidar'])
    # ....Extract measurements from data tree and set index
    lidar = lidar["measurements"].to_dataset().set_xindex("time")
    lidar
    return (lidar,)


@app.cell(expand_output=True)
def _(lidar):
    def lidar_plot(datestr):
        backscatter = lidar.beta_att.sel(time=datestr).transpose("range", "time")
        depolarization = lidar.linear_depol_ratio.sel(time=datestr).transpose("range", "time")

        # Logarithmic colors require positive values.
        backscatter = backscatter.where(backscatter > 0).compute()
        depolarization = depolarization.compute()


        common = dict(
            x="time",
            y="range",
            rasterize=True,
            aggregator="mean",
            cmap="Spectral_r",
            width=1000,
            height=400,
            ylim=(0, 8000),
            xlabel="Time",
            ylabel="Range (m)",
            colorbar=True,
        )

        upper = backscatter.rename("Attenuated backscatter (1/(m·sr))").hvplot.quadmesh(
            **common,
            title=f"TONE-ICO - {datestr}",
            logz=True,
            clim=(1e-7, 1e-4),
        )

        lower = depolarization.rename("Linear depolarization ratio").hvplot.quadmesh(
            **common,
            clim=(0, 0.7),
        )

        return (upper + lower).cols(1)

    return (lidar_plot,)


@app.cell
def _(mo):
    date = mo.ui.date(label="Start Date")
    return (date,)


@app.cell
def _(date, mo):
    mo.hstack([date])


@app.cell(expand_output=True)
def _(date, lidar_plot):
    lidar_plot(date.value.strftime('%Y-%m-%d'))


@app.cell
def _(date, lidar):
    lidar.beta_att_sum.sel(time=date.value.strftime('%Y-%m-%d')).hvplot.scatter(size=1)


@app.cell
def _(date, lidar):
    lidar.beta_att_sum.sel(time=date.value.strftime('%Y-%m-%d')).hvplot.violin()


@app.cell
def _(lidar):
    lidar.beta_att_sum.sel(time=slice('2025-03-01','2025-03-08')).hvplot.scatter(size=1)


@app.cell
def _(lidar):
    lidar.beta_att_sum.sel(time=slice('2025-03-01','2025-03-08')).hvplot.violin()


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Close the dask cluster
    """)


@app.cell
def _(client):
    client.close()


if __name__ == "__main__":
    app.run()
