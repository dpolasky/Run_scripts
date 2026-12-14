"""
copy the original and update various files/paths for a FragPipe folder to Windows paths.
Intended for viewing results in FP-PDV or running tools from a local Windows machine after running the analysis on the server.
"""
import shutil
import pathlib
import os
import sys
from Fragpipe_Batch_Runner import update_manifest_windows, update_folder_windows

# path = r"Z:\dpolasky\projects\Glyco\OPair_comparison\Nielsen_skin-TMT-oglyc\__FraggerResults\2025-01-21_semi-STAG-sc12x7_opair-deltas"
# path = r"Z:\crojaram\FPOP_Project\FPOP_DIA"
# path = r"Z:\dpolasky\projects\Glyco\pGlyco2\__FraggerResults\2025-02-12_1670-nh4-fe-na-mouse5"
# path = r"Z:\dpolasky\projects\_BuildTests\_results\2026-03-06_msf-extAA-1\glyco-N-TMT"
# path = r"Z:\dpolasky\projects\chemoproteomics\Hsu_Texas_DIA-chemoprot-TransfLearn\__FraggerResults\2026-02-06_DDA-open-diagmine"
# path = r"Z:\crojaram\Detailed_MO\Output\PXD001468\2025_June\dMO"
# path = r"D:\_software-tests-D\FPOP_reporter\DIA"
paths = [r"Z:\dpolasky\projects\Glyco\GlycoShepherd\__FraggerResults\2026-11-02_yeast_3species_fullDB"]
# paths = None


def update_glycoshepherd_config(fragpipe_folder_path):
    """

    :param fragpipe_folder_path:
    :return:
    """
    file_path = pathlib.Path(fragpipe_folder_path) / "glycoshepherd.config"
    if not os.path.exists(file_path):
        print('Warning: could not find glycoshepherd.config file {}'.format(file_path))
        return

    # save a copy
    copy_path = pathlib.Path(fragpipe_folder_path) / "glycoshepherd_copy.config"
    if not os.path.exists(copy_path):
        shutil.copy(file_path, copy_path)

    # update paths
    with open(file_path, 'r+') as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if 'database =' in line:
                lines[i] = update_folder_windows(line)
            elif 'dataset =' in line:
                lines[i] = update_folder_windows(line)
            elif "_list = " in line:
                lines[i] = update_folder_windows(line)
            elif "glyco_lib_path" in line:
                lines[i] = update_folder_windows(line)
            elif "lcms_dir" in line:
                lines[i] = update_folder_windows(line)
        f.seek(0)
        f.writelines(lines)
        f.truncate()


def update_shepherd_config(fragpipe_folder_path):
    """

    :param fragpipe_folder_path:
    :return:
    """
    file_path = pathlib.Path(fragpipe_folder_path) / "shepherd.config"
    if not os.path.exists(file_path):
        file_path = pathlib.Path(fragpipe_folder_path) / "glycoshepherd.config"
        if not os.path.exists(file_path):
            print('Warning: could not find shepherd.config file {}'.format(file_path))
            return

    # save a copy
    copy_path = pathlib.Path(fragpipe_folder_path) / "shepherd_copy.config"
    if not os.path.exists(copy_path):
        shutil.copy(file_path, copy_path)

    # update paths
    with open(file_path, 'r+') as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if 'database =' in line:
                lines[i] = update_folder_windows(line)
            elif 'dataset =' in line:
                lines[i] = update_folder_windows(line)
            elif "_list = " in line:
                lines[i] = update_folder_windows(line)
        f.seek(0)
        f.writelines(lines)
        f.truncate()


def update_manifest(fragpipe_folder_path):
    """

    :param fragpipe_folder_path:
    :return:
    """
    file_path = pathlib.Path(fragpipe_folder_path) / "fragpipe-files.fp-manifest"
    if not os.path.exists(file_path):
        print('Error: could not find manifest file {}'.format(file_path))
        exit(1)

    # save a copy
    copy_path = pathlib.Path(fragpipe_folder_path) / "fragpipe-files_copy.fp-manifest"
    if not os.path.exists(copy_path):
        shutil.copy(file_path, copy_path)

    # edit manifest
    update_manifest_windows(str(file_path))


def update_msfragger_params(fragpipe_folder_path):
    """

    :param fragpipe_folder_path:
    :return:
    """
    file_path = pathlib.Path(fragpipe_folder_path) / "fragger.params"
    if not os.path.exists(file_path):
        print('Warning: could not find msfragger params file {}'.format(file_path))
        return

    # save a copy
    copy_path = pathlib.Path(fragpipe_folder_path) / "fragger_copy.params"
    if not os.path.exists(copy_path):
        shutil.copy(file_path, copy_path)

    # edit params
    with open(file_path, 'r+') as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.startswith('database_name'):
                lines[i] = update_folder_windows(line)
        f.seek(0)
        f.writelines(lines)
        f.truncate()


def main(fragpipe_folder_path):
    """
    update the paths in the manifest and shepherd config files
    :param fragpipe_folder_path:
    :return:
    """
    update_manifest(fragpipe_folder_path)
    update_shepherd_config(fragpipe_folder_path)
    update_glycoshepherd_config(fragpipe_folder_path)
    update_msfragger_params(fragpipe_folder_path)


if __name__ == '__main__':
    if paths is None:
        # DirChooser is in the sibling PSM_scripts repo
        sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'PSM_scripts'))
        import DirChooser
        paths = DirChooser.ask_directories(title='Select the FragPipe results folder to update')
        if not paths:
            print('No folder selected')
            exit(1)
    for path in paths:
        main(path)
