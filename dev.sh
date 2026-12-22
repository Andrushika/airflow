n=$1; shift; mkdir -p /priv/up /priv/work; mount -t overlay overlay -o lowerdir=/store/envs/$n/up:/usr/local,upperdir=/priv/up,workdir=/priv/work$X /usr/local || exit 97; eval "$@"
