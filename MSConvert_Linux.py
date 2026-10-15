"""
Batch-convert all vendor raw files (e.g. Thermo .raw) in a directory on Linux with MSConvert. Vendor readers are
Windows-only, so this runs msconvert.exe under Wine using the official ProteoWizard image
(https://hub.docker.com/r/proteowizard/pwiz-skyline-i-agree-to-the-vendor-licenses). Using that image means you
agree to the vendor licenses: https://proteowizard.sourceforge.io/licenses.html

Files are converted in parallel, one msconvert process per file, with a log per file in <out_dir>/msconvert_logs.
Files that already have a complete output are skipped, so rerunning the same command retries only the failures.

Runtimes (--runtime):
    docker     (default) one container per file. Pulls the image on first use (~2 GB).
    apptainer  for HPC without docker (also uses `singularity` if apptainer is not installed). Wine refuses a
               prefix the user does not own, so a read-only .sif does not work. Build a sandbox you own once:
                   apptainer build --sandbox pwiz_sandbox docker://proteowizard/pwiz-skyline-i-agree-to-the-vendor-licenses
               then pass --image /path/to/pwiz_sandbox
    wine       call `wine msconvert` directly, e.g. from a shell inside the container

Anything after `--` is passed to msconvert verbatim and replaces DEFAULT_MSCONVERT_ARGS. Do not pass -o/--outdir.

Examples:
    python3 MSConvert_Linux.py /data/raw
    python3 MSConvert_Linux.py /data/raw -o /data/mzML -j 8
    python3 MSConvert_Linux.py /data/raw -o /data/mgf -- --mgf --filter "peakPicking vendor msLevel=2"
    python3 MSConvert_Linux.py /data/raw --runtime apptainer --image ~/pwiz_sandbox
"""

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# 'latest' follows new releases; pin a version tag (e.g. ':3.0.24138-16f52e4') to keep conversions reproducible
DOCKER_IMAGE = 'proteowizard/pwiz-skyline-i-agree-to-the-vendor-licenses:latest'
DEFAULT_MSCONVERT_ARGS = ['--mzML', '--64', '--zlib',
                          '--filter', 'peakPicking vendor msLevel=1-',
                          '--filter', 'zeroSamples removeExtra 1-']
DEFAULT_JOBS = 4
LOG_DIR_NAME = 'msconvert_logs'

# msconvert output format flags -> extension of the file it writes
FORMAT_EXTENSIONS = {
    '--mzML': '.mzML', '--mzXML': '.mzXML', '--mz5': '.mz5', '--mzMLb': '.mzMLb', '--mgf': '.mgf',
    '--text': '.txt', '--ms1': '.ms1', '--cms1': '.cms1', '--ms2': '.ms2', '--cms2': '.cms2',
}


def parse_args(argv):
    """
    Parse script arguments. Everything after the first '--' is kept as msconvert arguments.
    :param argv: command line arguments (without the script name)
    :type argv: list
    :return: parsed args, with msconvert arguments in args.msconvert_args
    :rtype: argparse.Namespace
    """
    if '--' in argv:
        split = argv.index('--')
        argv, msconvert_args = argv[:split], argv[split + 1:]
    else:
        msconvert_args = list(DEFAULT_MSCONVERT_ARGS)

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('input_dir', help='directory containing the files to convert')
    parser.add_argument('-o', '--out-dir', help='output directory (default: input_dir)')
    parser.add_argument('-j', '--jobs', type=int, default=DEFAULT_JOBS,
                        help='files to convert at once (default: {}). Each needs ~1-2 GB RAM'.format(DEFAULT_JOBS))
    parser.add_argument('--runtime', choices=['docker', 'apptainer', 'wine'], default='docker')
    parser.add_argument('--image', help='docker image (default: {}), or the sandbox directory for apptainer'.format(DOCKER_IMAGE))
    parser.add_argument('--ext', default='.raw', help='input extension, case-insensitive (default: .raw). Also e.g. .d, .wiff')
    parser.add_argument('--overwrite', action='store_true', help='reconvert files that already have a complete output')
    parser.add_argument('--dry-run', action='store_true', help='print the commands without running them')
    args = parser.parse_args(argv)

    if any(x in ('-o', '--outdir', '--outfile') or x.startswith(('--outdir=', '--outfile=')) for x in msconvert_args):
        parser.error('set the output directory with this script\'s -o/--out-dir, not in the msconvert arguments')
    if args.jobs < 1:
        parser.error('--jobs must be at least 1')
    args.msconvert_args = msconvert_args
    return args


def find_input_files(input_dir, extension):
    """
    Find files to convert. Includes directories, since Waters .raw and Bruker .d inputs are directories.
    :param input_dir: directory to search (not recursive)
    :type input_dir: str
    :param extension: file extension to match, case-insensitive
    :type extension: str
    :return: sorted list of full paths
    :rtype: list
    """
    return sorted(os.path.join(input_dir, x) for x in os.listdir(input_dir) if x.lower().endswith(extension.lower()))


def output_extension(msconvert_args):
    """
    Work out the extension msconvert will give its output files, so existing outputs can be found and checked.
    :param msconvert_args: msconvert arguments
    :type msconvert_args: list
    :return: extension, e.g. '.mzML' or '.mgf.gz'
    :rtype: str
    """
    extension = '.mzML'
    for index, arg in enumerate(msconvert_args):
        if arg in FORMAT_EXTENSIONS:
            extension = FORMAT_EXTENSIONS[arg]
        elif arg in ('-e', '--ext') and index + 1 < len(msconvert_args):
            extension = '.' + msconvert_args[index + 1].lstrip('.')
    if '-g' in msconvert_args or '--gzip' in msconvert_args:
        extension += '.gz'
    return extension


def is_complete(output_path, indexed=True):
    """
    Check that an output file exists and was fully written (msconvert can stop partway through a file). mzML files
    must end with their closing tag; other formats only need to be non-empty.
    :param output_path: path to the output file
    :type output_path: str
    :param indexed: whether mzML output is indexed (i.e. --noindex was not used)
    :type indexed: bool
    :return: True if complete
    :rtype: bool
    """
    if not os.path.isfile(output_path) or os.path.getsize(output_path) == 0:
        return False
    if not output_path.lower().endswith('.mzml'):
        return True
    with open(output_path, 'rb') as readfile:
        readfile.seek(max(0, os.path.getsize(output_path) - 1024))
        tail = readfile.read()
    return (b'</indexedmzML>' if indexed else b'</mzML>') in tail


def container_command(runtime, image, input_dir, output_dir):
    """
    Generate the command prefix that runs a program inside the container. Directories are mounted at the same path
    they have on the host, so paths need no translation, and the working directory is set to the output directory so
    that Wine resolves Unix paths through its Z: drive.
    :param runtime: 'docker', 'apptainer', or 'wine'
    :type runtime: str
    :param image: docker image name, or apptainer sandbox directory
    :type image: str
    :param input_dir: directory containing the input files (mounted read-only unless it is also the output dir)
    :type input_dir: str
    :param output_dir: directory to write outputs to
    :type output_dir: str
    :return: command prefix (empty for 'wine')
    :rtype: list
    """
    if runtime == 'wine':
        return []

    if runtime == 'docker':
        mounts = ['-v', '{0}:{0}'.format(output_dir)]
        if input_dir != output_dir:
            mounts += ['-v', '{0}:{0}:ro'.format(input_dir)]
        # --init so Ctrl-C reaches wine and stops the container
        return ['docker', 'run', '--rm', '--init', '-w', output_dir] + mounts + [image]

    apptainer = shutil.which('apptainer') or 'singularity'
    binds = ['-B', '{0}:{0}'.format(output_dir)]
    if input_dir != output_dir:
        binds += ['-B', '{0}:{0}:ro'.format(input_dir)]
    # --writable because Wine writes to its prefix inside the sandbox
    return [apptainer, 'exec', '--cleanenv', '--writable', '--pwd', output_dir] + binds + [image]


def convert_file(command, log_path, output_path, indexed):
    """
    Run msconvert on one file, logging its output, then check the output is complete.
    :param command: full command to run
    :type command: list
    :param log_path: file to write msconvert output to
    :type log_path: str
    :param output_path: expected output file
    :type output_path: str
    :param indexed: whether mzML output is indexed
    :type indexed: bool
    :return: (success, seconds taken)
    :rtype: tuple
    """
    start = time.time()
    with open(log_path, 'w') as logfile:
        logfile.write(' '.join(shlex.quote(x) for x in command) + '\n\n')
        logfile.flush()
        returncode = subprocess.run(command, stdout=logfile, stderr=subprocess.STDOUT,
                                    cwd=os.path.dirname(output_path)).returncode
    return returncode == 0 and is_complete(output_path, indexed), time.time() - start


def fix_ownership(image, output_dir, output_paths):
    """
    Docker runs msconvert as root, so outputs are root-owned on the host unless docker is rootless. Hand them back to
    the calling user so they can be moved or deleted without sudo.
    :param image: docker image (used only for its chown)
    :type image: str
    :param output_dir: output directory to mount
    :type output_dir: str
    :param output_paths: output files to check
    :type output_paths: list
    :return: void
    """
    if os.geteuid() == 0:
        return
    root_owned = [x for x in output_paths if os.path.exists(x) and os.stat(x).st_uid == 0]
    owner = '{}:{}'.format(os.getuid(), os.getgid())
    for start in range(0, len(root_owned), 500):
        subprocess.run(['docker', 'run', '--rm', '--entrypoint', 'chown', '-v', '{0}:{0}'.format(output_dir),
                        image, owner] + root_owned[start:start + 500])


def main(argv):
    """
    Convert all matching files in the input directory
    :param argv: command line arguments (without the script name)
    :type argv: list
    :return: exit code (0 if all files converted)
    :rtype: int
    """
    args = parse_args(argv)
    input_dir = os.path.realpath(args.input_dir)
    output_dir = os.path.realpath(args.out_dir) if args.out_dir else input_dir
    if not os.path.isdir(input_dir):
        print('Input directory not found: {}'.format(input_dir))
        return 2

    image = args.image
    if args.runtime == 'docker':
        image = image or DOCKER_IMAGE
    elif args.runtime == 'apptainer':
        image = os.path.realpath(os.path.expanduser(image)) if image else None
        if not image or not os.path.isdir(image):
            print('--runtime apptainer needs --image pointing to a sandbox directory you own. Build one with:\n'
                  '    apptainer build --sandbox pwiz_sandbox docker://{}'.format(DOCKER_IMAGE))
            return 2
    executable = {'docker': 'docker', 'apptainer': 'apptainer', 'wine': 'wine'}[args.runtime]
    if not args.dry_run and not (shutil.which(executable) or (args.runtime == 'apptainer' and shutil.which('singularity'))):
        print('{} not found on PATH'.format(executable))
        return 2

    extension = output_extension(args.msconvert_args)
    indexed = '--noindex' not in args.msconvert_args
    input_files = find_input_files(input_dir, args.ext)
    if not input_files:
        print('No {} files found in {}'.format(args.ext, input_dir))
        return 2

    jobs = []
    for input_path in input_files:
        output_path = os.path.join(output_dir, os.path.splitext(os.path.basename(input_path))[0] + extension)
        if not args.overwrite and is_complete(output_path, indexed):
            continue
        jobs.append((input_path, output_path))
    print('{} {} files found, {} already converted, {} to convert'.format(
        len(input_files), args.ext, len(input_files) - len(jobs), len(jobs)))
    print('msconvert args: {}'.format(' '.join(shlex.quote(x) for x in args.msconvert_args)))

    log_dir = os.path.join(output_dir, LOG_DIR_NAME)
    prefix = container_command(args.runtime, image, input_dir, output_dir)
    commands = [prefix + ['wine', 'msconvert', input_path, '-o', output_dir] + args.msconvert_args
                for input_path, _ in jobs]
    if args.dry_run:
        for command in commands:
            print(' '.join(shlex.quote(x) for x in command))
        return 0
    if not jobs:
        return 0
    # create directories as the calling user before docker can create them as root
    os.makedirs(log_dir, exist_ok=True)
    # pull once up front, rather than every parallel job pulling at the same time
    if args.runtime == 'docker' and subprocess.run(['docker', 'image', 'inspect', image], stdout=subprocess.DEVNULL,
                                                   stderr=subprocess.DEVNULL).returncode != 0:
        if subprocess.run(['docker', 'pull', image]).returncode != 0:
            print('Could not pull {}'.format(image))
            return 2

    failed = []
    start = time.time()
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {}
        for (input_path, output_path), command in zip(jobs, commands):
            log_path = os.path.join(log_dir, os.path.basename(input_path) + '.log')
            futures[pool.submit(convert_file, command, log_path, output_path, indexed)] = (input_path, log_path)
        try:
            for count, future in enumerate(as_completed(futures), start=1):
                input_path, log_path = futures[future]
                success, seconds = future.result()
                if not success:
                    failed.append((input_path, log_path))
                print('[{}/{}] {} {} ({:.1f} min)'.format(count, len(jobs), 'done  ' if success else 'FAILED',
                                                         os.path.basename(input_path), seconds / 60), flush=True)
        except KeyboardInterrupt:
            # running conversions get the Ctrl-C too; don't start the queued ones
            for future in futures:
                future.cancel()
            raise

    if args.runtime == 'docker':
        fix_ownership(image, output_dir, [output_path for _, output_path in jobs])

    print('Converted {} of {} files in {:.1f} min'.format(len(jobs) - len(failed), len(jobs), (time.time() - start) / 60))
    if failed:
        print('Failed (rerun the same command to retry only these):')
        for input_path, log_path in failed:
            print('    {}  (log: {})'.format(os.path.basename(input_path), log_path))
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
