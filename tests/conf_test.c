/* conf_test FILE -- read FILE as ytran.conf and print what ytran takes from it, or the error. */
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include "ytran_conf.h"

static const char *s(const char *v) { return v ? v : "-"; }

int main(int argc, char **argv)
{
	struct ytran_conf c;
	struct model_config *m;
	char err[1200];
	int r;
	if (argc != 2) { fputs("usage: conf_test FILE\n", stderr); return 2; }
	r = ytran_conf_read(argv[1], &c, err, sizeof err);
	if (r < 0) { fprintf(stderr, "%s: %s\n", argv[1], strerror(errno)); return 2; }
	if (r > 0) { fprintf(stderr, "%s\n", err); return 1; }
	printf("default %s\n", s(c.default_model));
	for (m = c.models; m; m = m->next)
		printf("[%s] name=%s endpoint=%s api_key=%s api_key_file=%s prices=%g %g %g %g\n", m->section,
		       s(m->name), s(m->endpoint), s(m->api_key), s(m->api_key_file), m->pi, m->pcw, m->pcr, m->po);
	ytran_conf_free(&c);
	return 0;
}
