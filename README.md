# network_builder


Set up a virtual environment via Anaconda prompt
  - `conda create --name network_builder`
  
Install the following libraries
  - `conda install geopandas`
  - `conda install networkx`
  - `conda install pymssql`
  - `conda install yaml`
  - `pip install pyyaml` 
  - `pip install rasterstats` 
      - if unable to install, first install GDAL and rasterio from wheel [following directions here](https://rasterio.readthedocs.io/en/latest/installation.html#windows) 
  
  
Update INRO path file from Emme to point to network_builder environment
    - Tools -> Application Options -> Modeller -> Python Path: `C:\anaconda\envs\network_builder`
    - Apply
    - Install Modeller Package
    
Activate network_builder environment and run the code after adjusting settings in **config.yaml** and **network_config.yaml**
  - `activate network_builder`
  - `python build_network.py`

Managed links use the directional `IJLanesHOV` and `JILanesHOV` values to
determine their permitted direction. Each active HOV code must be present in
both `hov_modes` and `hov_lanes` in the configuration. An unmapped code raises
an error identifying the time period and affected edge IDs.
