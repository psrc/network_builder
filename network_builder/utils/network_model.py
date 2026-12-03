"""
Concrete Pandera Schema for Edges table.

All 144 columns are explicitly defined in this file and reject null values.
"""

from typing import ClassVar, List

from pandera import DataFrameModel, Field
from pandera.typing import Series


class Network_Model:
    class Edges(DataFrameModel):
        """
        Concrete Edges schema for AM, MD, PM, EV, and NI periods.
    
        All 144 columns are explicitly defined below and reject null values.
        This is what a schema ACTUALLY LOOKS LIKE.
        """
    
        # ========== REQUIRED STATIC COLUMNS ==========
        ID: Series[int] = Field(description="Unique edge identifier", metadata={"directional": False, "thin_compare": False})
        INode: Series[int] = Field(description="From node ID", metadata={"directional": False, "thin_compare": False})
        JNode: Series[int] = Field(description="To node ID", metadata={"directional": False, "thin_compare": False})
        FacilityType: Series[str] = Field(description="Facility type", metadata={"directional": False, "thin_compare": True})
        LinkType: Series[str] = Field(description="Link type", metadata={"directional": False, "thin_compare": True})
        PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False}, nullable=False)
    
        # ========== ADDITIONAL STATIC COLUMNS ==========
        NewFacilityType: Series[str] = Field(description="New facility type", metadata={"directional": False, "thin_compare": True}, nullable=False)
        projRteID: Series[str] = Field(description="Project route ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
        Oneway: Series[int] = Field(description="One-way indicator", metadata={"directional": False, "thin_compare": True}, nullable=False)
        CountID: Series[int] = Field(description="Count ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
        CountyID: Series[int] = Field(description="County ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
        Processing: Series[str] = Field(description="Processing status", metadata={"directional": False, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - GP LANES ==========
        IJLanesGPAM: Series[float] = Field(description="IJ GP lanes - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesGPMD: Series[float] = Field(description="IJ GP lanes - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesGPPM: Series[float] = Field(description="IJ GP lanes - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesGPEV: Series[float] = Field(description="IJ GP lanes - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesGPNI: Series[float] = Field(description="IJ GP lanes - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesGPAM: Series[float] = Field(description="JI GP lanes - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesGPMD: Series[float] = Field(description="JI GP lanes - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesGPPM: Series[float] = Field(description="JI GP lanes - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesGPEV: Series[float] = Field(description="JI GP lanes - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesGPNI: Series[float] = Field(description="JI GP lanes - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - HOV LANES ==========
        IJLanesHOVAM: Series[float] = Field(description="IJ HOV lanes - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesHOVMD: Series[float] = Field(description="IJ HOV lanes - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesHOVPM: Series[float] = Field(description="IJ HOV lanes - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesHOVEV: Series[float] = Field(description="IJ HOV lanes - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLanesHOVNI: Series[float] = Field(description="IJ HOV lanes - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesHOVAM: Series[float] = Field(description="JI HOV lanes - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesHOVMD: Series[float] = Field(description="JI HOV lanes - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesHOVPM: Series[float] = Field(description="JI HOV lanes - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesHOVEV: Series[float] = Field(description="JI HOV lanes - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesHOVNI: Series[float] = Field(description="JI HOV lanes - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - GP ADJUSTMENTS ==========
        IJlanesGPadjust: Series[float] = Field(description="IJ GP lanes adjustment", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIlanesGPadjust: Series[float] = Field(description="JI GP lanes adjustment", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - SPEED LIMITS ==========
        IJSpeedLimitAM: Series[float] = Field(description="IJ speed limit - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJSpeedLimitMD: Series[float] = Field(description="IJ speed limit - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJSpeedLimitPM: Series[float] = Field(description="IJ speed limit - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJSpeedLimitEV: Series[float] = Field(description="IJ speed limit - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJSpeedLimitNI: Series[float] = Field(description="IJ speed limit - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISpeedLimitAM: Series[float] = Field(description="JI speed limit - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISpeedLimitMD: Series[float] = Field(description="JI speed limit - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISpeedLimitPM: Series[float] = Field(description="JI speed limit - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISpeedLimitEV: Series[float] = Field(description="JI speed limit - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISpeedLimitNI: Series[float] = Field(description="JI speed limit - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - VD FUNCTION ==========
        IJVDFuncAM: Series[int] = Field(description="IJ VD function - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJVDFuncMD: Series[int] = Field(description="IJ VD function - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJVDFuncPM: Series[int] = Field(description="IJ VD function - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJVDFuncEV: Series[int] = Field(description="IJ VD function - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJVDFuncNI: Series[int] = Field(description="IJ VD function - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIVDFuncAM: Series[int] = Field(description="JI VD function - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIVDFuncMD: Series[int] = Field(description="JI VD function - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIVDFuncPM: Series[int] = Field(description="JI VD function - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIVDFuncEV: Series[int] = Field(description="JI VD function - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIVDFuncNI: Series[int] = Field(description="JI VD function - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - LANE CAPACITY GP ==========
        IJLaneCapGPAM: Series[float] = Field(description="IJ lane capacity GP - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapGPMD: Series[float] = Field(description="IJ lane capacity GP - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapGPPM: Series[float] = Field(description="IJ lane capacity GP - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapGPEV: Series[float] = Field(description="IJ lane capacity GP - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapGPNI: Series[float] = Field(description="IJ lane capacity GP - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapGPAM: Series[float] = Field(description="JI lane capacity GP - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapGPMD: Series[float] = Field(description="JI lane capacity GP - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapGPPM: Series[float] = Field(description="JI lane capacity GP - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapGPEV: Series[float] = Field(description="JI lane capacity GP - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapGPNI: Series[float] = Field(description="JI lane capacity GP - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - LANE CAPACITY HOV ==========
        IJLaneCapHOVAM: Series[float] = Field(description="IJ lane capacity HOV - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapHOVMD: Series[float] = Field(description="IJ lane capacity HOV - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapHOVPM: Series[float] = Field(description="IJ lane capacity HOV - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapHOVEV: Series[float] = Field(description="IJ lane capacity HOV - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJLaneCapHOVNI: Series[float] = Field(description="IJ lane capacity HOV - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapHOVAM: Series[float] = Field(description="JI lane capacity HOV - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapHOVMD: Series[float] = Field(description="JI lane capacity HOV - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapHOVPM: Series[float] = Field(description="JI lane capacity HOV - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapHOVEV: Series[float] = Field(description="JI lane capacity HOV - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILaneCapHOVNI: Series[float] = Field(description="JI lane capacity HOV - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - SIDEWALKS ==========
        IJSideWalks: Series[float] = Field(description="IJ sidewalks", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JISideWalks: Series[float] = Field(description="JI sidewalks", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - BIKE LANES ==========
        IJBikeLanes: Series[float] = Field(description="IJ bike lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIBikeLanes: Series[float] = Field(description="JI bike lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - BIKE TYPE ==========
        IJBikeType: Series[str] = Field(description="IJ bike type", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JIBikeType: Series[str] = Field(description="JI bike type", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - TRANSIT LANES ==========
        IJLanesTR: Series[float] = Field(description="IJ transit lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesTR: Series[float] = Field(description="JI transit lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== DIRECTIONAL - TRUCK LANES ==========
        IJLanesTK: Series[float] = Field(description="IJ truck lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JILanesTK: Series[float] = Field(description="JI truck lanes", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - SOV ==========
        IJtollSOVAM: Series[float] = Field(description="IJ toll SOV - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollSOVMD: Series[float] = Field(description="IJ toll SOV - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollSOVPM: Series[float] = Field(description="IJ toll SOV - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollSOVEV: Series[float] = Field(description="IJ toll SOV - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollSOVNI: Series[float] = Field(description="IJ toll SOV - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollSOVAM: Series[float] = Field(description="JI toll SOV - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollSOVMD: Series[float] = Field(description="JI toll SOV - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollSOVPM: Series[float] = Field(description="JI toll SOV - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollSOVEV: Series[float] = Field(description="JI toll SOV - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollSOVNI: Series[float] = Field(description="JI toll SOV - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - HOV2 ==========
        IJtollHOV2AM: Series[float] = Field(description="IJ toll HOV2 - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV2MD: Series[float] = Field(description="IJ toll HOV2 - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV2PM: Series[float] = Field(description="IJ toll HOV2 - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV2EV: Series[float] = Field(description="IJ toll HOV2 - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV2NI: Series[float] = Field(description="IJ toll HOV2 - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV2AM: Series[float] = Field(description="JI toll HOV2 - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV2MD: Series[float] = Field(description="JI toll HOV2 - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV2PM: Series[float] = Field(description="JI toll HOV2 - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV2EV: Series[float] = Field(description="JI toll HOV2 - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV2NI: Series[float] = Field(description="JI toll HOV2 - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - HOV3 ==========
        IJtollHOV3AM: Series[float] = Field(description="IJ toll HOV3 - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV3MD: Series[float] = Field(description="IJ toll HOV3 - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV3PM: Series[float] = Field(description="IJ toll HOV3 - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV3EV: Series[float] = Field(description="IJ toll HOV3 - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollHOV3NI: Series[float] = Field(description="IJ toll HOV3 - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV3AM: Series[float] = Field(description="JI toll HOV3 - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV3MD: Series[float] = Field(description="JI toll HOV3 - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV3PM: Series[float] = Field(description="JI toll HOV3 - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV3EV: Series[float] = Field(description="JI toll HOV3 - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollHOV3NI: Series[float] = Field(description="JI toll HOV3 - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - TRUCK LIGHT ==========
        IJtollTrkLtAM: Series[float] = Field(description="IJ toll truck light - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkLtMD: Series[float] = Field(description="IJ toll truck light - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkLtPM: Series[float] = Field(description="IJ toll truck light - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkLtEV: Series[float] = Field(description="IJ toll truck light - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkLtNI: Series[float] = Field(description="IJ toll truck light - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkLtAM: Series[float] = Field(description="JI toll truck light - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkLtMD: Series[float] = Field(description="JI toll truck light - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkLtPM: Series[float] = Field(description="JI toll truck light - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkLtEV: Series[float] = Field(description="JI toll truck light - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkLtNI: Series[float] = Field(description="JI toll truck light - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - TRUCK MEDIUM ==========
        IJtollTrkMedAM: Series[float] = Field(description="IJ toll truck medium - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkMedMD: Series[float] = Field(description="IJ toll truck medium - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkMedPM: Series[float] = Field(description="IJ toll truck medium - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkMedEV: Series[float] = Field(description="IJ toll truck medium - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkMedNI: Series[float] = Field(description="IJ toll truck medium - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkMedAM: Series[float] = Field(description="JI toll truck medium - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkMedMD: Series[float] = Field(description="JI toll truck medium - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkMedPM: Series[float] = Field(description="JI toll truck medium - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkMedEV: Series[float] = Field(description="JI toll truck medium - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkMedNI: Series[float] = Field(description="JI toll truck medium - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
    
        # ========== TOLL - TRUCK HEAVY ==========
        IJtollTrkHvyAM: Series[float] = Field(description="IJ toll truck heavy - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkHvyMD: Series[float] = Field(description="IJ toll truck heavy - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkHvyPM: Series[float] = Field(description="IJ toll truck heavy - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkHvyEV: Series[float] = Field(description="IJ toll truck heavy - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        IJtollTrkHvyNI: Series[float] = Field(description="IJ toll truck heavy - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkHvyAM: Series[float] = Field(description="JI toll truck heavy - AM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkHvyMD: Series[float] = Field(description="JI toll truck heavy - MD", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkHvyPM: Series[float] = Field(description="JI toll truck heavy - PM", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkHvyEV: Series[float] = Field(description="JI toll truck heavy - EV", metadata={"directional": True, "thin_compare": True}, nullable=False)
        JItollTrkHvyNI: Series[float] = Field(description="JI toll truck heavy - NI", metadata={"directional": True, "thin_compare": True}, nullable=False)
        class Config:
            coerce = True
            strict = False

    edges_columns: ClassVar[List[str]] = list(Edges.__annotations__)

# All 144 declared columns are non-nullable.
