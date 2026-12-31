# %%
from socket import gethostname
hostname = gethostname()
print(f"Hostname is: {hostname}")

from dask.distributed import Client, SubprocessCluster
if 'snow' in hostname:
    # ....SubprocessCluster starts workers without re-running this file, so no
    #     `if __name__ == '__main__':` guard is needed
    client = Client(SubprocessCluster(n_workers=8, threads_per_worker=4))
else:
    client = Client(processes=False)
client

# %%
import icechunk
import pandas as pd
import xarray as xr
import hvplot.xarray
import holoviews as hv

hv.extension("bokeh")

# %%
def read_level0_data_repo(repo_L0_bucket, repo_group):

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
        dt = xr.open_datatree(session.store, engine='zarr', consolidated=False, chunks={}, group=repo_group)
        return dt
    elif 'radiosonde' in repo_L0_bucket:
        # ....Radiosonde data are stored as an xarray DataTree
        dt = xr.open_datatree(session.store, engine='zarr', consolidated=True)
        return dt    
    else:
        # ....All other TONe-ICO data are stored as xarray DataSets
        ds = xr.open_zarr(session.store, consolidated=False)
        return ds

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
        width=800,
        height=300,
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

# %%
repo = {
    'aws_troll':    'automatic-weather-station-troll-station.level0.repo',
    'aws_airfield': 'automatic-weather-station-troll-airfield.level0.repo',
    'radar':        'doppler-scanning-cloud-radar-level0-repo',
    'lidar':        'depolarisation-lidar-ceilometer-level0-repo',
    'sonde':        'radiosonde-level0-repo',
    'mwr':          'scanning-microwave-radiometer-level0-repo',
}

# %%
lidar = read_level0_data_repo(repo['lidar'], 'measurements')
lidar

# %%
lidar.beta_att_sum.sel(time='2026-12-30').hvplot()

# %%
lidar_plot('2026-12-30')

# %%
client.close()

# %%
